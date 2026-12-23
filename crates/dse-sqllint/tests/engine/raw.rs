//! Structural rule: outside the `OracleConn` wrapper module, code must not name
//! the `oracle` crate's connection, statement or pool types at all.
//!
//! The call-site lint infers receivers; this rule does not. Any path that
//! reaches `oracle::{Connection, Connector, Statement, StatementBuilder, Batch,
//! BatchBuilder, pool, conn}` is a finding: through a crate alias
//! (`use oracle as o`, `extern crate oracle as o`), a `use` rename, a glob, a
//! type alias, an `Arc<oracle::Connection>` field, or a UFCS call such as
//! `oracle::Connection::query(&c, ..)`. Product code must then obtain
//! connections as `OracleSession` / `OracleConn`, whose SQL entry points run
//! the runtime guard. An explicit deref of a guarded connection
//! (`(*conn).query(..)`, `conn.deref().query(..)`) is also a finding.
//! Exceptions (the wrapper module, fixture owner connections) are file-level
//! allowlist entries with `contains = "[raw-oracle]"`.

use super::{Finding, ORACLE_SQL_METHODS, line};
use std::collections::BTreeSet;
use syn::visit::{self, Visit};

/// Prefix of every finding of this rule (allowlist entries match on it).
pub const TAG: &str = "[raw-oracle]";

/// Items of the `oracle` crate that only the wrapper module may name.
pub const FORBIDDEN: &[&str] = &[
    "Connection",
    "Connector",
    "Statement",
    "StatementBuilder",
    "Batch",
    "BatchBuilder",
    "pool",
    "conn",
];

pub fn findings(rel: &str, ast: &syn::File) -> Vec<Finding> {
    let mut aliases = AliasCollector {
        crate_names: BTreeSet::from(["oracle".to_string()]),
    };
    aliases.visit_file(ast);
    let mut v = RawVisitor {
        rel,
        crate_names: aliases.crate_names,
        function: Vec::new(),
        out: Vec::new(),
    };
    v.visit_file(ast);
    v.out
}

/// Names that refer to the `oracle` crate in this file.
struct AliasCollector {
    crate_names: BTreeSet<String>,
}

impl<'ast> Visit<'ast> for AliasCollector {
    fn visit_item_extern_crate(&mut self, i: &'ast syn::ItemExternCrate) {
        if i.ident == "oracle"
            && let Some((_, r)) = &i.rename
        {
            self.crate_names.insert(r.to_string());
        }
    }

    fn visit_item_use(&mut self, i: &'ast syn::ItemUse) {
        collect_crate_renames(&i.tree, &mut Vec::new(), &mut self.crate_names);
    }
}

fn collect_crate_renames(t: &syn::UseTree, prefix: &mut Vec<String>, out: &mut BTreeSet<String>) {
    match t {
        syn::UseTree::Path(p) => {
            prefix.push(p.ident.to_string());
            collect_crate_renames(&p.tree, prefix, out);
            prefix.pop();
        }
        syn::UseTree::Rename(r) => {
            let is_crate = (prefix.is_empty() && r.ident == "oracle")
                || (prefix.len() == 1 && prefix[0] == "oracle" && r.ident == "self");
            if is_crate {
                out.insert(r.rename.to_string());
            }
        }
        syn::UseTree::Group(g) => {
            for t in &g.items {
                collect_crate_renames(t, prefix, out);
            }
        }
        _ => {}
    }
}

struct RawVisitor<'a> {
    rel: &'a str,
    crate_names: BTreeSet<String>,
    function: Vec<String>,
    out: Vec<Finding>,
}

impl RawVisitor<'_> {
    fn push(&mut self, span: proc_macro2::Span, what: String) {
        self.out.push(Finding {
            file: self.rel.to_string(),
            line: line(span),
            function: self
                .function
                .last()
                .cloned()
                .unwrap_or_else(|| "<module>".into()),
            message: format!(
                "{TAG} {what} outside the OracleConn wrapper module; take `&OracleConn<'_>` or hold an `OracleSession` so the runtime guard applies"
            ),
        });
    }

    fn is_crate(&self, ident: &syn::Ident) -> bool {
        self.crate_names.contains(&ident.to_string())
    }

    fn use_tree(&mut self, t: &syn::UseTree, prefix: &mut Vec<syn::Ident>) {
        let at_crate = prefix.len() == 1 && self.is_crate(&prefix[0]);
        match t {
            syn::UseTree::Path(p) => {
                if at_crate && FORBIDDEN.contains(&p.ident.to_string().as_str()) {
                    self.push(p.ident.span(), format!("`use` names `oracle::{}`", p.ident));
                    return;
                }
                prefix.push(p.ident.clone());
                self.use_tree(&p.tree, prefix);
                prefix.pop();
            }
            syn::UseTree::Name(n) => {
                if at_crate && FORBIDDEN.contains(&n.ident.to_string().as_str()) {
                    self.push(n.ident.span(), format!("`use` names `oracle::{}`", n.ident));
                }
            }
            syn::UseTree::Rename(r) => {
                if at_crate && FORBIDDEN.contains(&r.ident.to_string().as_str()) {
                    self.push(
                        r.ident.span(),
                        format!("`use` renames `oracle::{}` to `{}`", r.ident, r.rename),
                    );
                }
            }
            syn::UseTree::Glob(g) => {
                if at_crate {
                    self.push(
                        g.star_token.spans[0],
                        "`use oracle::*` imports the connection types".into(),
                    );
                }
            }
            syn::UseTree::Group(g) => {
                for t in &g.items {
                    self.use_tree(t, prefix);
                }
            }
        }
    }
}

impl<'ast> Visit<'ast> for RawVisitor<'_> {
    fn visit_item_fn(&mut self, i: &'ast syn::ItemFn) {
        self.function.push(i.sig.ident.to_string());
        visit::visit_item_fn(self, i);
        self.function.pop();
    }

    fn visit_impl_item_fn(&mut self, i: &'ast syn::ImplItemFn) {
        self.function.push(i.sig.ident.to_string());
        visit::visit_impl_item_fn(self, i);
        self.function.pop();
    }

    fn visit_trait_item_fn(&mut self, i: &'ast syn::TraitItemFn) {
        self.function.push(i.sig.ident.to_string());
        visit::visit_trait_item_fn(self, i);
        self.function.pop();
    }

    fn visit_item_use(&mut self, i: &'ast syn::ItemUse) {
        self.use_tree(&i.tree, &mut Vec::new());
    }

    fn visit_path(&mut self, p: &'ast syn::Path) {
        let segs: Vec<_> = p.segments.iter().collect();
        if segs.len() >= 2
            && self.is_crate(&segs[0].ident)
            && FORBIDDEN.contains(&segs[1].ident.to_string().as_str())
        {
            let name = segs
                .iter()
                .take(3)
                .map(|s| s.ident.to_string())
                .collect::<Vec<_>>()
                .join("::");
            self.push(segs[1].ident.span(), format!("names `{name}`"));
        }
        visit::visit_path(self, p);
    }

    fn visit_expr_method_call(&mut self, m: &'ast syn::ExprMethodCall) {
        let method = m.method.to_string();
        if ORACLE_SQL_METHODS.iter().any(|(n, _)| *n == method) {
            let mut recv = &*m.receiver;
            while let syn::Expr::Paren(p) = recv {
                recv = &p.expr;
            }
            let derefs = match recv {
                syn::Expr::Unary(u) => matches!(u.op, syn::UnOp::Deref(_)),
                syn::Expr::MethodCall(inner) => inner.method == "deref",
                _ => false,
            };
            if derefs {
                self.push(
                    m.method.span(),
                    format!("explicit deref before `.{method}(..)` skips the guarded method"),
                );
            }
        }
        visit::visit_expr_method_call(self, m);
    }
}
