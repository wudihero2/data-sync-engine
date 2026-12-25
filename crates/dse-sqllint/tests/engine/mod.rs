//! Static Oracle SQL bind lint.
//!
//! Finds every call that hands SQL text to the `oracle` crate and proves the
//! text is drawn from a bounded set: literals, constants, approved builders and
//! locals bound from those. Approved builders are checked themselves: each
//! `format!`/`write!`/`push_str` may interpolate only validated identifiers,
//! placeholders, other builders or allowlisted integer constants. Literal SQL
//! text is tokenized and must not contain value literals.

pub mod conn_loop;
pub mod raw;
pub mod registry;

#[path = "../../../dse-source-oracle/src/sql_guard.rs"]
#[allow(dead_code)]
pub mod sql_guard;

use proc_macro2::Span;
use quote::ToTokens;
use registry::{Dialect, Registry, SqlFn};
use sql_guard::HOLE;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::visit::{self, Visit};
use syn::{Expr, Pat, Stmt, Token};

/// Oracle `Connection` methods whose first argument is SQL text, with arity.
pub const ORACLE_SQL_METHODS: &[(&str, usize)] = &[
    ("query", 2),
    ("query_as", 2),
    ("query_named", 2),
    ("query_as_named", 2),
    ("query_row", 2),
    ("query_row_as", 2),
    ("query_row_named", 2),
    ("query_row_as_named", 2),
    ("execute", 2),
    ("execute_named", 2),
    ("statement", 1),
    ("batch", 2),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Product code: every rule applies.
    Product,
    /// Tests and fixture harnesses: fixed literal text and fixture DDL are
    /// accepted; formatting a value into a query or DML is not.
    Fixture,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Finding {
    pub file: String,
    pub line: usize,
    pub function: String,
    pub message: String,
}

impl std::fmt::Display for Finding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}:{} in `{}`: {}",
            self.file, self.line, self.function, self.message
        )
    }
}

#[derive(Debug, Default)]
pub struct Stats {
    pub files: usize,
    pub call_sites: usize,
    /// Call sites whose receiver type context shows an Oracle connection.
    pub verified_receivers: usize,
    /// Same-named calls skipped because they are awaited (async drivers).
    pub skipped_async: usize,
    pub sink_calls: usize,
    pub builders_checked: usize,
    pub per_crate: BTreeMap<String, usize>,
}

#[derive(Debug, Clone)]
enum ConstKind {
    Str(String, usize),
    Int,
    Other,
}

type TypeDef = (String, Vec<String>, HashMap<String, String>);

/// `crates/<name>/` of a workspace-relative path.
fn crate_dir(rel: &str) -> &str {
    rel.match_indices('/')
        .nth(1)
        .map_or(rel, |(i, _)| &rel[..i])
}

/// Workspace-wide facts collected before linting.
#[derive(Default)]
pub struct Globals {
    consts: HashMap<String, ConstKind>,
    /// Integer constant values (literal initializers, or another constant).
    int_values: HashMap<String, Expr>,
    /// Struct field name -> every declared type of a field with that name.
    field_types: HashMap<String, HashSet<String>>,
    /// Function name -> every declared return type of a function so named.
    fn_returns: HashMap<String, HashSet<String>>,
    /// Struct or enum name -> its definitions: (crate dir, generic
    /// parameter names, field name -> type).
    structs: HashMap<String, Vec<TypeDef>>,
    /// Function name -> parameter names (without `self`), per definition file.
    fns: HashMap<(String, String), Vec<String>>,
}

impl Globals {
    /// Value of an integer constant, following `const A: usize = B;`.
    pub fn int_value(&self, name: &str) -> Option<u64> {
        let mut name = name.to_string();
        for _ in 0..8 {
            match self.int_values.get(&name)? {
                Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Int(i),
                    ..
                }) => return i.base10_parse().ok(),
                Expr::Path(p) => name = last_seg(&p.path),
                _ => return None,
            }
        }
        None
    }

    /// A field name declared only with numeric types in the scanned crates.
    pub fn numeric_field(&self, name: &str) -> bool {
        self.field_types
            .get(name)
            .is_some_and(|tys| !tys.is_empty() && tys.iter().all(|t| is_numeric_type(t)))
    }

    /// Declared type of field `field` of a value of type `ty` (e.g.
    /// `&Chunk<i64>`), with struct generics substituted; `None` when the
    /// struct or field is unknown.
    pub fn field_type(&self, ty: &str, field: &str, rel: &str) -> Option<String> {
        let t = ty.replace([' ', '&'], "");
        let t = t.strip_prefix("mut").unwrap_or(&t);
        let (name, args) = match t.split_once('<') {
            Some((n, rest)) => (n, rest.strip_suffix('>').unwrap_or(rest)),
            None => (t, ""),
        };
        let name = name.rsplit("::").next().unwrap_or(name);
        let defs = self.structs.get(name)?;
        // A same-named type of the current crate wins; otherwise the name
        // must be unique in the scanned crates.
        let local: Vec<&TypeDef> = defs.iter().filter(|d| d.0 == crate_dir(rel)).collect();
        let (_, generics, fields) = match (local.as_slice(), defs.as_slice()) {
            ([d], _) => *d,
            ([], [d]) => d,
            _ => return None,
        };
        let fty = fields.get(field)?.replace(' ', "");
        if generics.is_empty() {
            return Some(fty);
        }
        // Substitute generic parameters token by token (`Option<T>` with
        // `T = i64` is `Option<i64>`).
        let args: Vec<&str> = args.split(',').collect();
        let mut out = String::new();
        let mut word = String::new();
        let flush = |word: &mut String, out: &mut String| {
            match generics.iter().position(|g| g == word) {
                Some(i) => out.push_str(args.get(i).copied().unwrap_or("?")),
                None => out.push_str(word),
            }
            word.clear();
        };
        for c in fty.chars() {
            if c.is_alphanumeric() || c == '_' {
                word.push(c);
            } else {
                flush(&mut word, &mut out);
                out.push(c);
            }
        }
        flush(&mut word, &mut out);
        Some(out)
    }

    /// Every function so named returns a number (`Result<N>` and `Option<N>`
    /// count: `?` / `unwrap` take the number out).
    pub fn returns_numeric(&self, name: &str) -> bool {
        self.fn_returns.get(name).is_some_and(|tys| {
            !tys.is_empty()
                && tys.iter().all(|t| {
                    let t = t.replace(' ', "");
                    let t = t
                        .strip_prefix("Result<")
                        .and_then(|r| r.strip_suffix('>'))
                        .map(|r| r.split(',').next().unwrap_or(r).to_string())
                        .unwrap_or(t);
                    is_numeric_type(&t)
                })
        })
    }

    pub fn has_fn(&self, file: &str, name: &str) -> bool {
        self.fns.contains_key(&(file.to_string(), name.to_string()))
    }

    pub fn params_of(&self, f: &SqlFn) -> Option<&Vec<String>> {
        self.fns.get(&(f.file.to_string(), f.fn_name().to_string()))
    }
}

pub struct SourceFile {
    pub rel: String,
    pub crate_name: String,
    pub ast: syn::File,
}

pub fn parse_source(rel: &str, crate_name: &str, src: &str) -> Result<SourceFile, String> {
    let ast = syn::parse_file(src).map_err(|e| {
        let l = e.span().start();
        format!("{rel}:{}:{}: parse error: {e}", l.line, l.column)
    })?;
    Ok(SourceFile {
        rel: rel.to_string(),
        crate_name: crate_name.to_string(),
        ast,
    })
}

/// Crates under `crates/` whose manifest depends on the `oracle` crate.
/// Crates under `crates/` whose manifest depends on `dep`.
pub fn crates_depending_on(root: &Path, dep: &str) -> Vec<(String, PathBuf)> {
    let mut out = Vec::new();
    let mut dirs: Vec<_> = std::fs::read_dir(root.join("crates"))
        .expect("crates dir")
        .flatten()
        .map(|e| e.path())
        .collect();
    dirs.sort();
    for dir in dirs {
        let Ok(manifest) = std::fs::read_to_string(dir.join("Cargo.toml")) else {
            continue;
        };
        let depends = manifest.lines().any(|l| {
            let l = l.trim_start();
            l.strip_prefix(dep)
                .is_some_and(|r| r.starts_with(' ') || r.starts_with('=') || r.starts_with('.'))
        });
        if depends {
            let name = dir.file_name().unwrap().to_string_lossy().into_owned();
            out.push((name, dir));
        }
    }
    out
}

pub fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> = rd.flatten().map(|e| e.path()).collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            rust_files(&p, out);
        } else if p.extension().is_some_and(|e| e == "rs") {
            out.push(p);
        }
    }
}

pub fn collect_globals(files: &[SourceFile]) -> Globals {
    let mut g = Globals::default();
    struct C<'a> {
        g: &'a mut Globals,
        rel: &'a str,
    }
    impl<'ast> Visit<'ast> for C<'_> {
        fn visit_item_const(&mut self, i: &'ast syn::ItemConst) {
            let kind = const_kind(&i.ty, &i.expr);
            if matches!(kind, ConstKind::Int) {
                self.g
                    .int_values
                    .insert(i.ident.to_string(), (*i.expr).clone());
            }
            self.g.consts.insert(i.ident.to_string(), kind);
            visit::visit_item_const(self, i);
        }
        fn visit_item_static(&mut self, i: &'ast syn::ItemStatic) {
            let kind = const_kind(&i.ty, &i.expr);
            self.g.consts.insert(i.ident.to_string(), kind);
            visit::visit_item_static(self, i);
        }
        fn visit_item_struct(&mut self, i: &'ast syn::ItemStruct) {
            let generics = i
                .generics
                .type_params()
                .map(|t| t.ident.to_string())
                .collect();
            let fields = i
                .fields
                .iter()
                .filter_map(|f| {
                    let id = f.ident.as_ref()?;
                    Some((id.to_string(), f.ty.to_token_stream().to_string()))
                })
                .collect();
            self.g
                .structs
                .entry(i.ident.to_string())
                .or_default()
                .push((crate_dir(self.rel).to_string(), generics, fields));
            visit::visit_item_struct(self, i);
        }
        fn visit_item_enum(&mut self, i: &'ast syn::ItemEnum) {
            let generics = i
                .generics
                .type_params()
                .map(|t| t.ident.to_string())
                .collect();
            let mut fields = HashMap::new();
            for v in &i.variants {
                for f in &v.fields {
                    if let Some(id) = &f.ident {
                        fields
                            .entry(id.to_string())
                            .or_insert_with(|| f.ty.to_token_stream().to_string());
                    }
                }
            }
            self.g
                .structs
                .entry(i.ident.to_string())
                .or_default()
                .push((crate_dir(self.rel).to_string(), generics, fields));
            visit::visit_item_enum(self, i);
        }
        fn visit_field(&mut self, f: &'ast syn::Field) {
            if let Some(id) = &f.ident {
                self.g
                    .field_types
                    .entry(id.to_string())
                    .or_default()
                    .insert(f.ty.to_token_stream().to_string());
            }
            visit::visit_field(self, f);
        }
        fn visit_signature(&mut self, s: &'ast syn::Signature) {
            let params = s
                .inputs
                .iter()
                .filter_map(|a| match a {
                    syn::FnArg::Typed(t) => Some(pat_name(&t.pat)),
                    syn::FnArg::Receiver(_) => None,
                })
                .collect();
            // The first definition wins (product code precedes test mocks).
            self.g
                .fns
                .entry((self.rel.to_string(), s.ident.to_string()))
                .or_insert(params);
            let ret = match &s.output {
                syn::ReturnType::Default => "()".to_string(),
                syn::ReturnType::Type(_, t) => t.to_token_stream().to_string(),
            };
            self.g
                .fn_returns
                .entry(s.ident.to_string())
                .or_default()
                .insert(ret);
        }
    }
    for f in files {
        C {
            g: &mut g,
            rel: &f.rel,
        }
        .visit_file(&f.ast);
    }
    g
}

fn const_kind(ty: &syn::Type, expr: &Expr) -> ConstKind {
    let ty = ty.to_token_stream().to_string().replace(' ', "");
    if ty.contains("str") {
        if let Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(s),
            ..
        }) = expr
        {
            return ConstKind::Str(s.value(), line(s.span()));
        }
        return ConstKind::Other;
    }
    if matches!(
        ty.as_str(),
        "usize" | "u8" | "u16" | "u32" | "u64" | "i8" | "i16" | "i32" | "i64" | "isize" | "f64"
    ) {
        ConstKind::Int
    } else {
        ConstKind::Other
    }
}

fn pat_name(p: &Pat) -> String {
    match p {
        Pat::Ident(i) => i.ident.to_string(),
        Pat::Type(t) => pat_name(&t.pat),
        Pat::Reference(r) => pat_name(&r.pat),
        _ => "_".into(),
    }
}

fn line(s: Span) -> usize {
    s.start().line
}

fn last_seg(path: &syn::Path) -> String {
    path.segments
        .last()
        .map(|s| s.ident.to_string())
        .unwrap_or_default()
}

fn is_const_name(s: &str) -> bool {
    s.chars().any(|c| c.is_ascii_uppercase())
        && s.chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

fn has_cfg_test(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|a| {
        let p = a.path();
        if p.is_ident("test") {
            return true;
        }
        if p.is_ident("cfg") {
            let t = a.to_token_stream().to_string();
            return t.contains("test") && !t.contains("not (test") && !t.contains("not(test");
        }
        false
    })
}

/// Lint one file. Findings are not yet filtered by the allowlist.
pub fn lint_file(
    file: &SourceFile,
    reg: &Registry,
    globals: &Globals,
    stats: &mut Stats,
) -> Vec<Finding> {
    let base_mode = if reg
        .fixture_crates
        .iter()
        .any(|(c, _)| *c == file.crate_name)
        || file.rel.contains("/tests/")
        || file.rel.contains("/benches/")
        || file.rel.contains("/examples/")
    {
        Mode::Fixture
    } else {
        Mode::Product
    };
    let mut l = FileLinter {
        file,
        reg,
        globals,
        stats,
        findings: Vec::new(),
        mode_stack: vec![base_mode],
        aliases: use_renames(&file.ast),
    };
    l.items(&file.ast.items);
    if reg.dialect == Dialect::Oracle {
        l.findings.extend(raw::findings(&file.rel, &file.ast));
    }
    l.findings.sort();
    l.findings.dedup();
    l.findings
}

struct FileLinter<'a> {
    file: &'a SourceFile,
    reg: &'a Registry,
    globals: &'a Globals,
    stats: &'a mut Stats,
    findings: Vec<Finding>,
    mode_stack: Vec<Mode>,
    /// `use path::name as alias` in this file: alias -> name.
    aliases: HashMap<String, String>,
}

fn use_renames(ast: &syn::File) -> HashMap<String, String> {
    struct V(HashMap<String, String>);
    impl<'ast> Visit<'ast> for V {
        fn visit_use_rename(&mut self, r: &'ast syn::UseRename) {
            self.0.insert(r.rename.to_string(), r.ident.to_string());
        }
    }
    let mut v = V(HashMap::new());
    v.visit_file(ast);
    v.0
}

impl FileLinter<'_> {
    fn mode(&self) -> Mode {
        *self.mode_stack.last().unwrap()
    }

    fn items(&mut self, items: &[syn::Item]) {
        for it in items {
            self.item(it);
        }
    }

    fn with_attrs(&mut self, attrs: &[syn::Attribute], f: impl FnOnce(&mut Self)) {
        let m = if has_cfg_test(attrs) {
            Mode::Fixture
        } else {
            self.mode()
        };
        self.mode_stack.push(m);
        f(self);
        self.mode_stack.pop();
    }

    fn item(&mut self, it: &syn::Item) {
        match it {
            syn::Item::Fn(f) => self.with_attrs(&f.attrs, |s| {
                s.function(&f.sig, &f.block, None);
            }),
            syn::Item::Mod(m) => self.with_attrs(&m.attrs, |s| {
                if let Some((_, items)) = &m.content {
                    s.items(items);
                }
            }),
            syn::Item::Impl(imp) => self.with_attrs(&imp.attrs, |s| {
                let ty = imp.self_ty.to_token_stream().to_string();
                for ii in &imp.items {
                    if let syn::ImplItem::Fn(f) = ii {
                        s.with_attrs(&f.attrs, |s| {
                            s.function(&f.sig, &f.block, Some(&ty));
                        });
                    }
                }
            }),
            syn::Item::Trait(t) => self.with_attrs(&t.attrs, |s| {
                for ti in &t.items {
                    if let syn::TraitItem::Fn(f) = ti
                        && let Some(b) = &f.default
                    {
                        s.with_attrs(&f.attrs, |s| s.function(&f.sig, b, None));
                    }
                }
            }),
            syn::Item::Const(c) => self.const_item(&c.ident, &c.expr),
            syn::Item::Static(c) => self.const_item(&c.ident, &c.expr),
            _ => {}
        }
    }

    /// SQL constants are checked where they are defined.
    fn const_item(&mut self, ident: &syn::Ident, expr: &Expr) {
        if self.mode() != Mode::Product || self.reg.dialect != Dialect::Oracle {
            return;
        }
        if let Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(s),
            ..
        }) = expr
        {
            let v = s.value();
            if looks_like_sql(&v) {
                for issue in sql_guard::literal_issues(&v) {
                    self.findings.push(Finding {
                        file: self.file.rel.clone(),
                        line: line(s.span()),
                        function: ident.to_string(),
                        message: format!(
                            "SQL constant contains {} literal {}; bind it (:n) or allowlist it in sql_guard.rs",
                            issue.kind, issue.literal
                        ),
                    });
                }
            }
        }
    }

    fn function(&mut self, sig: &syn::Signature, block: &syn::Block, impl_ty: Option<&str>) {
        let name = sig.ident.to_string();
        // The runtime guard wrapper forwards its `sql` argument verbatim;
        // its callers are the checked call sites.
        let forwarder = impl_ty.is_some_and(|t| {
            let t = t.replace(' ', "");
            self.reg
                .forwarders
                .iter()
                .any(|(f, ty, _)| *f == self.file.rel && t.split('<').next() == Some(*ty))
        });
        let builder = self.reg.builder(&self.file.rel, &name);
        let sink = self.reg.sink(&self.file.rel, &name);
        // Fixture builders are registered for tracing only; their bodies are
        // fixture DDL and DML, checked where the result reaches Oracle.
        let check_body = builder.is_some() && self.mode() == Mode::Product;
        if check_body {
            self.stats.builders_checked += 1;
        }
        let mut sql_params: HashSet<String> = builder
            .or(sink)
            .map(|f| f.sql_params.iter().map(|s| s.to_string()).collect())
            .unwrap_or_default();
        if forwarder {
            sql_params.insert("sql".into());
        }
        let mut cx = FnCx {
            fl: self,
            name: name.clone(),
            builder: check_body,
            sql_params,
            scopes: vec![HashMap::new()],
            awaited: HashSet::new(),
            excluded: 0,
            depth: 0,
            overrides: Vec::new(),
            self_ty: impl_ty.map(str::to_string),
        };
        for input in &sig.inputs {
            if let syn::FnArg::Typed(t) = input {
                cx.bind_typed(&t.pat, &t.ty);
            }
        }
        let sites_before = cx.fl.stats.call_sites + cx.fl.stats.sink_calls;
        cx.visit_block(block);
        // Lists matter where SQL of this dialect is built or sent: registered
        // builders and sinks, and functions with a driver call site.
        let sends = self.stats.call_sites + self.stats.sink_calls > sites_before;
        if self.reg.dialect != Dialect::Oracle
            && self.mode() == Mode::Product
            && (builder.is_some() || sink.is_some() || sends)
        {
            self.list_shape(&name, block);
        }
    }

    /// IN lists and OR chains must be built only by registered functions
    /// that name a cap no larger than `MAX_LIST_ITEMS`.
    fn list_shape(&mut self, name: &str, block: &syn::Block) {
        struct V {
            hits: Vec<(usize, String)>,
        }
        impl<'ast> Visit<'ast> for V {
            fn visit_expr_method_call(&mut self, m: &'ast syn::ExprMethodCall) {
                if m.method == "join"
                    && let Some(Expr::Lit(syn::ExprLit {
                        lit: syn::Lit::Str(sep),
                        ..
                    })) = m.args.first()
                    && sep.value().trim().eq_ignore_ascii_case("or")
                {
                    self.hits
                        .push((line(sep.span()), "an OR chain (`.join(\" OR \")`)".into()));
                }
                visit::visit_expr_method_call(self, m);
            }
            fn visit_lit_str(&mut self, s: &'ast syn::LitStr) {
                let u = s.value().to_ascii_uppercase();
                let u = format!(" {}", u.split_whitespace().collect::<Vec<_>>().join(" "));
                // A word `IN (` followed by a hole, or ending the piece.
                let word_in = |pat: &str| {
                    u.match_indices(pat).any(|(i, _)| {
                        !u[..i]
                            .chars()
                            .next_back()
                            .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
                    })
                };
                if word_in("IN ({") || u.trim_end().ends_with(" IN (") {
                    self.hits.push((line(s.span()), "an IN list".into()));
                }
            }
            fn visit_macro(&mut self, mac: &'ast syn::Macro) {
                if let Ok(args) =
                    mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated)
                {
                    for a in &args {
                        self.visit_expr(a);
                    }
                }
            }
        }
        let mut v = V { hits: vec![] };
        v.visit_block(block);
        if v.hits.is_empty() {
            return;
        }
        let file = self.file.rel.clone();
        let (l, what) = v.hits[0].clone();
        let Some(cap) = self.reg.list_cap(&file, name) else {
            self.findings.push(Finding {
                file,
                line: l,
                function: name.to_string(),
                message: format!(
                    "builds {what} without a registered cap; chunk by a cap of at most {} items and register the function in LIST_CAPS",
                    registry::MAX_LIST_ITEMS
                ),
            });
            return;
        };
        let body = block.to_token_stream().to_string();
        let names_cap = body
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .any(|t| t == cap);
        let value = self.globals.int_value(cap);
        let msg = if !names_cap {
            Some(format!("builds {what} but never refers to its cap `{cap}`"))
        } else {
            match value {
                None => Some(format!(
                    "cap `{cap}` is not an integer constant the lint can read"
                )),
                Some(v) if v > registry::MAX_LIST_ITEMS => Some(format!(
                    "cap `{cap}` = {v} exceeds MAX_LIST_ITEMS = {}",
                    registry::MAX_LIST_ITEMS
                )),
                Some(_) => None,
            }
        };
        if let Some(message) = msg {
            self.findings.push(Finding {
                file,
                line: l,
                function: name.to_string(),
                message,
            });
        }
    }
}

fn looks_like_sql(s: &str) -> bool {
    let u = s.trim_start().to_ascii_uppercase();
    [
        "SELECT ", "SELECT\n", "INSERT ", "UPDATE ", "DELETE ", "MERGE ", "WITH ",
    ]
    .iter()
    .any(|k| u.starts_with(k))
        && (u.contains(" FROM ")
            || u.contains(" INTO ")
            || u.contains(" SET ")
            || u.contains("\nFROM "))
}

/// Names bound by struct-pattern fields that are numeric: by the declared
/// type of the matched value `ty` when known, else by field name.
fn numeric_pattern_fields(p: &Pat, g: &Globals, ty: Option<&str>, rel: &str) -> HashSet<String> {
    let mut out = HashSet::new();
    fn go(p: &Pat, g: &Globals, ty: Option<&str>, rel: &str, out: &mut HashSet<String>) {
        match p {
            Pat::Struct(st) => {
                for f in &st.fields {
                    let numeric = match &f.member {
                        syn::Member::Named(m) => {
                            let m = m.to_string();
                            match ty.and_then(|t| g.field_type(t, &m, rel)) {
                                Some(t) => is_numeric_type(&t),
                                None => g.numeric_field(&m),
                            }
                        }
                        syn::Member::Unnamed(_) => false,
                    };
                    if numeric {
                        for id in pat_idents(&f.pat) {
                            out.insert(id);
                        }
                    } else {
                        go(&f.pat, g, None, rel, out);
                    }
                }
            }
            Pat::Reference(r) => go(&r.pat, g, ty, rel, out),
            Pat::Tuple(t) => t.elems.iter().for_each(|e| go(e, g, None, rel, out)),
            Pat::TupleStruct(t) => t.elems.iter().for_each(|e| go(e, g, None, rel, out)),
            Pat::Or(o) => o.cases.iter().for_each(|e| go(e, g, ty, rel, out)),
            Pat::Paren(pp) => go(&pp.pat, g, ty, rel, out),
            Pat::Type(t) => go(&t.pat, g, ty, rel, out),
            _ => {}
        }
    }
    go(p, g, ty, rel, &mut out);
    out
}

fn pat_idents(p: &Pat) -> Vec<String> {
    let mut out = Vec::new();
    fn go(p: &Pat, out: &mut Vec<String>) {
        match p {
            Pat::Ident(i) => {
                out.push(i.ident.to_string());
                if let Some((_, sub)) = &i.subpat {
                    go(sub, out);
                }
            }
            Pat::Type(t) => go(&t.pat, out),
            Pat::Reference(r) => go(&r.pat, out),
            Pat::Tuple(t) => t.elems.iter().for_each(|e| go(e, out)),
            Pat::TupleStruct(t) => t.elems.iter().for_each(|e| go(e, out)),
            Pat::Struct(s) => s.fields.iter().for_each(|f| go(&f.pat, out)),
            Pat::Slice(s) => s.elems.iter().for_each(|e| go(e, out)),
            Pat::Or(o) => o.cases.iter().for_each(|e| go(e, out)),
            Pat::Paren(pp) => go(&pp.pat, out),
            _ => {}
        }
    }
    go(p, &mut out);
    out
}

#[derive(Clone)]
enum Binding {
    /// Value expressions that flow into the variable: the initializer plus
    /// every later `push_str`, `+=`, `=` or `write!`.
    Exprs(Vec<Expr>, Option<Box<Binding>>, Vec<Problem>),
    /// Function parameter with its type.
    Param(String),
    /// Closure parameter whose values come from iterating this expression.
    Derived(Box<Expr>),
    /// Closure parameter passed in by `checkout().spawn/run(...)`: an Oracle
    /// connection, never SQL.
    Connection,
    /// Unknown source.
    Opaque,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    /// A whole SQL statement handed to Oracle.
    Statement,
    /// A value interpolated into SQL text.
    Fragment,
}

#[derive(Clone)]
struct Problem {
    line: usize,
    msg: String,
}

struct FnCx<'a, 'b> {
    fl: &'a mut FileLinter<'b>,
    name: String,
    builder: bool,
    sql_params: HashSet<String>,
    scopes: Vec<HashMap<String, Binding>>,
    awaited: HashSet<usize>,
    excluded: usize,
    depth: usize,
    /// While classifying a binding's initializer, its own name refers to the
    /// binding it shadowed.
    overrides: Vec<(String, Option<Binding>)>,
    /// The `impl` self type of a method.
    self_ty: Option<String>,
}

const QUOTED_HOLE: &str = "formatted value inside a quoted literal";

/// Calls whose arguments are error, log or assertion text, never SQL.
fn excluded_call(path: &syn::Path) -> bool {
    let segs: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
    segs.iter()
        .any(|s| s.ends_with("Error") || s == "Err" || s == "anyhow")
        || segs.len() >= 2 && segs[segs.len() - 2].ends_with("Error")
}

const EXCLUDED_METHODS: &[&str] = &[
    "map_err",
    "ok_or_else",
    "ok_or",
    "unwrap_or_else",
    "expect",
    "context",
    "with_context",
    "inspect_err",
];

const EXCLUDED_MACROS: &[&str] = &[
    "panic",
    "unreachable",
    "todo",
    "unimplemented",
    "assert",
    "assert_eq",
    "assert_ne",
    "debug_assert",
    "debug_assert_eq",
    "debug_assert_ne",
    "println",
    "eprintln",
    "print",
    "eprint",
    "trace",
    "debug",
    "info",
    "warn",
    "error",
    "bail",
    "anyhow",
    "ensure",
];

/// `mysql_async::prelude::Queryable` methods whose first argument is SQL text,
/// with arity. Calls must be awaited.
pub const DORIS_SQL_METHODS: &[(&str, usize)] = &[
    ("query", 1),
    ("query_drop", 1),
    ("query_first", 1),
    ("query_iter", 1),
    ("query_map", 2),
    ("query_fold", 3),
    ("exec", 2),
    ("exec_drop", 2),
    ("exec_first", 2),
    ("exec_iter", 2),
    ("exec_map", 3),
    ("exec_fold", 4),
    ("exec_batch", 2),
    ("prep", 1),
];

/// `sqlx` free functions whose first argument is SQL text.
pub const SQLX_SQL_FNS: &[&str] = &[
    "query",
    "query_as",
    "query_scalar",
    "query_with",
    "query_as_with",
    "query_scalar_with",
    "raw_sql",
];

/// `sqlx::Executor` methods that take SQL text when called on a pool,
/// connection or transaction (one argument, awaited).
pub const SQLX_EXECUTOR_METHODS: &[&str] = &[
    "execute",
    "execute_many",
    "fetch",
    "fetch_all",
    "fetch_one",
    "fetch_optional",
    "fetch_many",
];

/// Methods whose result is a number regardless of the receiver.
const INT_METHODS: &[&str] = &[
    "len",
    "count",
    "count_ones",
    "leading_zeros",
    "trailing_zeros",
    "as_secs",
    "as_millis",
    "as_micros",
    "as_nanos",
    "as_secs_f64",
    "subsec_nanos",
    "subsec_micros",
    "num_seconds",
    "num_milliseconds",
    "timestamp",
    "timestamp_millis",
    "timestamp_micros",
    "is_empty",
    "is_some",
    "is_none",
    "checked_add",
    "checked_sub",
    "checked_mul",
    "checked_div",
    "checked_rem",
    "saturating_add",
    "saturating_sub",
    "saturating_mul",
    "wrapping_add",
    "wrapping_sub",
    "wrapping_mul",
    "rows_affected",
    "last_insert_id",
    "count_ones",
];

/// Methods that keep a numeric receiver numeric.
const INT_PRESERVING_METHODS: &[&str] = &[
    "min",
    "max",
    "clamp",
    "abs",
    "pow",
    "div_ceil",
    "ok_or",
    "ok_or_else",
    "unwrap",
    "unwrap_or",
    "unwrap_or_default",
    "expect",
    "get",
    "clone",
    "to_owned",
];

/// `return`, `break`, `continue` or a panicking macro: no value flows out.
fn diverges(e: &Expr) -> bool {
    match e {
        Expr::Return(_) | Expr::Break(_) | Expr::Continue(_) => true,
        Expr::Macro(m) => matches!(
            last_seg(&m.mac.path).as_str(),
            "panic" | "unreachable" | "todo" | "unimplemented" | "bail"
        ),
        Expr::Block(b) => matches!(b.block.stmts.last(), Some(Stmt::Expr(e, _)) if diverges(e)),
        _ => false,
    }
}

/// A number, or a tuple of numbers.
fn numeric_type_tree(ty: &syn::Type) -> bool {
    match ty {
        syn::Type::Tuple(t) => !t.elems.is_empty() && t.elems.iter().all(numeric_type_tree),
        syn::Type::Paren(p) => numeric_type_tree(&p.elem),
        t => is_numeric_type(&t.to_token_stream().to_string()),
    }
}

fn is_numeric_type(ty: &str) -> bool {
    let t = ty.replace([' ', '&'], "");
    let t = t.strip_prefix("mut").unwrap_or(&t);
    // `Option<N>` has no `Display`; its value reaches SQL only unwrapped.
    let t = t
        .strip_prefix("Option<")
        .and_then(|r| r.strip_suffix('>'))
        .unwrap_or(t);
    matches!(
        t,
        "u8" | "u16"
            | "u32"
            | "u64"
            | "u128"
            | "usize"
            | "i8"
            | "i16"
            | "i32"
            | "i64"
            | "i128"
            | "isize"
            | "f32"
            | "f64"
            | "bool"
            | "NonZeroU32"
            | "NonZeroU64"
            | "NonZeroUsize"
    )
}

/// Methods that pass their receiver's SQL text through unchanged.
const PASSTHROUGH_METHODS: &[&str] = &[
    "clone",
    "to_string",
    "to_owned",
    "as_str",
    "as_ref",
    "as_deref",
    "borrow",
    "into",
    "unwrap",
    "unwrap_or_default",
    "trim",
    "trim_end",
    "trim_start",
    "to_ascii_uppercase",
    "to_uppercase",
    "iter",
    "into_iter",
    "collect",
    "concat",
    "as_slice",
    "cloned",
    "copied",
    "flatten",
    "rev",
    "into_owned",
    "deref",
    "first",
    "last",
    "get",
    "take",
    "skip",
    "enumerate",
    "to_vec",
    "filter",
    "transpose",
    "find",
    "expect",
    "peekable",
    "zip",
    "values",
    "keys",
    "pop",
    "next",
];

impl FnCx<'_, '_> {
    fn mode(&self) -> Mode {
        self.fl.mode()
    }

    fn dialect(&self) -> Dialect {
        self.fl.reg.dialect
    }

    /// Registry name for a callee, following this file's `use .. as` renames.
    fn canon(&self, name: &str) -> String {
        self.fl
            .aliases
            .get(name)
            .cloned()
            .unwrap_or_else(|| name.to_string())
    }

    /// Whether `e` is a number or boolean, so its `Display` text cannot carry
    /// SQL syntax (Doris and sqlx rules).
    fn int_like(&self, e: &Expr, depth: usize) -> bool {
        if depth > 20 {
            return false;
        }
        let d = depth + 1;
        match e {
            Expr::Lit(l) => matches!(
                l.lit,
                syn::Lit::Int(_) | syn::Lit::Float(_) | syn::Lit::Bool(_)
            ),
            Expr::Cast(c) => is_numeric_type(&c.ty.to_token_stream().to_string()),
            Expr::Paren(p) => self.int_like(&p.expr, d),
            Expr::Group(g) => self.int_like(&g.expr, d),
            Expr::Reference(r) => self.int_like(&r.expr, d),
            Expr::Try(t) => self.int_like(&t.expr, d),
            Expr::Await(a) => self.int_like(&a.base, d),
            Expr::Unary(u) => match u.op {
                syn::UnOp::Neg(_) | syn::UnOp::Deref(_) => self.int_like(&u.expr, d),
                _ => false,
            },
            Expr::Binary(b) => {
                use syn::BinOp::*;
                matches!(
                    b.op,
                    Add(_)
                        | Sub(_)
                        | Mul(_)
                        | Div(_)
                        | Rem(_)
                        | Shl(_)
                        | Shr(_)
                        | BitAnd(_)
                        | BitOr(_)
                        | BitXor(_)
                ) && self.int_like(&b.left, d)
                    && self.int_like(&b.right, d)
            }
            Expr::MethodCall(m) => {
                let n = m.method.to_string();
                if INT_METHODS.contains(&n.as_str()) || self.fl.globals.returns_numeric(&n) {
                    return true;
                }
                INT_PRESERVING_METHODS.contains(&n.as_str()) && self.int_like(&m.receiver, d)
            }
            Expr::Call(c) => match &*c.func {
                Expr::Path(p) => {
                    let segs: Vec<String> = p
                        .path
                        .segments
                        .iter()
                        .map(|s| s.ident.to_string())
                        .collect();
                    if self.fl.globals.returns_numeric(&last_seg(&p.path)) {
                        return true;
                    }
                    segs.len() == 2
                        && is_numeric_type(&segs[0])
                        && matches!(segs[1].as_str(), "from" | "try_from" | "MAX" | "MIN")
                }
                _ => false,
            },
            Expr::Field(f) => match &f.member {
                syn::Member::Named(id) => match self.expr_type(e, 0) {
                    Some(t) => is_numeric_type(&t),
                    None => self.fl.globals.numeric_field(&id.to_string()),
                },
                syn::Member::Unnamed(_) => false,
            },
            // A range is not `Display`; this types `for i in 0..n` loop variables.
            Expr::Range(r) => {
                r.start.as_ref().is_none_or(|x| self.int_like(x, d))
                    && r.end.as_ref().is_none_or(|x| self.int_like(x, d))
            }
            Expr::Match(m) => m
                .arms
                .iter()
                .all(|a| diverges(&a.body) || self.int_like(&a.body, d)),
            Expr::If(i) => {
                self.block_int_like(&i.then_branch, d)
                    && i.else_branch
                        .as_ref()
                        .is_some_and(|(_, e)| diverges(e) || self.int_like(e, d))
            }
            Expr::Block(b) => self.block_int_like(&b.block, d),
            Expr::Path(p) if p.path.segments.len() == 1 => {
                let name = last_seg(&p.path);
                match self.lookup(&name) {
                    Some(Binding::Param(ty)) => is_numeric_type(ty),
                    // `Some(e)` / `Ok(e)` from a numeric value.
                    Some(Binding::Derived(src)) => self.int_like(src, d),
                    Some(Binding::Exprs(v, _, checked)) => {
                        checked.is_empty() && !v.is_empty() && v.iter().all(|x| self.int_like(x, d))
                    }
                    Some(_) => false,
                    None => matches!(self.fl.globals.consts.get(&name), Some(ConstKind::Int)),
                }
            }
            Expr::Path(p) => {
                let segs: Vec<String> = p
                    .path
                    .segments
                    .iter()
                    .map(|s| s.ident.to_string())
                    .collect();
                (segs.len() == 2 && is_numeric_type(&segs[0]))
                    || matches!(
                        self.fl.globals.consts.get(&last_seg(&p.path)),
                        Some(ConstKind::Int)
                    )
            }
            _ => false,
        }
    }

    /// Declared type of a `self`, typed-parameter or field-access expression.
    fn expr_type(&self, e: &Expr, depth: usize) -> Option<String> {
        if depth > 8 {
            return None;
        }
        match e {
            Expr::Path(p) if p.path.is_ident("self") => self.self_ty.clone(),
            Expr::Path(p) if p.path.segments.len() == 1 => match self.lookup(&last_seg(&p.path)) {
                Some(Binding::Param(ty)) => Some(ty.clone()),
                // An element of `xs.iter()` (the name is the whole element).
                Some(Binding::Derived(src)) if matches!(&**src, Expr::MethodCall(m) if m.method == "iter" || m.method == "into_iter") =>
                {
                    let src = src.clone();
                    self.expr_type(&src, depth + 1)
                }
                _ => None,
            },
            // Elements of `xs.iter()` where `xs: &[T]` or `Vec<T>`.
            Expr::MethodCall(m)
                if matches!(m.method.to_string().as_str(), "iter" | "into_iter") =>
            {
                let t = self
                    .expr_type(&m.receiver, depth + 1)?
                    .replace([' ', '&'], "");
                let t = t.strip_prefix("mut").unwrap_or(&t);
                t.strip_prefix('[')
                    .and_then(|r| r.strip_suffix(']'))
                    .or_else(|| t.strip_prefix("Vec<").and_then(|r| r.strip_suffix('>')))
                    .map(str::to_string)
            }
            Expr::Paren(p) => self.expr_type(&p.expr, depth + 1),
            Expr::Reference(r) => self.expr_type(&r.expr, depth + 1),
            Expr::Field(f) => match &f.member {
                syn::Member::Named(id) => {
                    let base = self.expr_type(&f.base, depth + 1)?;
                    self.fl
                        .globals
                        .field_type(&base, &id.to_string(), &self.fl.file.rel)
                }
                syn::Member::Unnamed(_) => None,
            },
            _ => None,
        }
    }

    /// Bind a pattern against its declared type, splitting tuples so that
    /// `|&(i, p): &(usize, Probe)|` types `i` and `p` separately.
    fn bind_typed(&mut self, pat: &Pat, ty: &syn::Type) {
        match (pat, ty) {
            (Pat::Reference(r), syn::Type::Reference(t)) => self.bind_typed(&r.pat, &t.elem),
            (Pat::Paren(p), _) => self.bind_typed(&p.pat, ty),
            (_, syn::Type::Paren(t)) => self.bind_typed(pat, &t.elem),
            (Pat::Tuple(pt), syn::Type::Tuple(tt)) if pt.elems.len() == tt.elems.len() => {
                for (p, t) in pt.elems.iter().zip(tt.elems.iter()) {
                    self.bind_typed(p, t);
                }
            }
            _ => {
                let t = ty.to_token_stream().to_string();
                for id in pat_idents(pat) {
                    self.bind(id, Binding::Param(t.clone()));
                }
            }
        }
    }

    fn bind(&mut self, name: String, b: Binding) {
        self.scopes.last_mut().unwrap().insert(name, b);
    }

    fn lookup(&self, name: &str) -> Option<&Binding> {
        if let Some((_, b)) = self.overrides.iter().rev().find(|(n, _)| n == name) {
            return b.as_ref();
        }
        self.scopes.iter().rev().find_map(|s| s.get(name))
    }

    /// A later piece of a mutable SQL variable. It is classified now, while
    /// the locals it refers to are in scope.
    fn contribute(&mut self, name: &str, e: Expr) {
        let known = self
            .scopes
            .iter()
            .rev()
            .find_map(|s| s.get(name))
            .is_some_and(|b| matches!(b, Binding::Exprs(..)));
        if !known {
            return;
        }
        let problems = self.classify(&e, Role::Fragment);
        for s in self.scopes.iter_mut().rev() {
            if let Some(b) = s.get_mut(name) {
                if let Binding::Exprs(_, _, p) = b {
                    p.extend(problems);
                }
                return;
            }
        }
    }

    fn push_finding(&mut self, line: usize, message: String) {
        // Doris / sqlx fixtures (tests, harness crates) are counted, not
        // checked: their SQL carries only test-generated names and values.
        if self.mode() == Mode::Fixture && !self.fl.reg.check_fixtures {
            return;
        }
        let f = Finding {
            file: self.fl.file.rel.clone(),
            line,
            function: self.name.clone(),
            message,
        };
        self.fl.findings.push(f);
    }

    /// Bind the names of `pat`, whose values come from `src`. Struct-pattern
    /// fields declared numeric in the workspace are bound as numbers.
    fn bind_from(&mut self, pat: &Pat, src: &Expr) {
        // `for (i, x) in it.enumerate()`: `i` is a `usize`.
        if let (Pat::Tuple(pt), Expr::MethodCall(m)) = (pat, src)
            && m.method == "enumerate"
            && pt.elems.len() == 2
        {
            for id in pat_idents(&pt.elems[0]) {
                self.bind(id, Binding::Param("usize".into()));
            }
            self.bind_from(&pt.elems[1], &m.receiver);
            return;
        }
        let ty = self.expr_type(src, 0);
        let numeric =
            numeric_pattern_fields(pat, self.fl.globals, ty.as_deref(), &self.fl.file.rel);
        for id in pat_idents(pat) {
            let b = if numeric.contains(&id) {
                Binding::Param("i64".into())
            } else {
                Binding::Derived(Box::new(src.clone()))
            };
            self.bind(id, b);
        }
    }

    fn bind_pattern(&mut self, pat: &Pat, init: Option<&Expr>) {
        match (pat, init) {
            (Pat::Tuple(pt), Some(Expr::Tuple(et))) if pt.elems.len() == et.elems.len() => {
                for (p, e) in pt.elems.iter().zip(et.elems.iter()) {
                    self.bind_pattern(p, Some(e));
                }
            }
            // Rust checks the annotation, so a numeric `let` is a number.
            (Pat::Type(t), _) if numeric_type_tree(&t.ty) => self.bind_typed(&t.pat, &t.ty),
            (Pat::Type(t), _) => self.bind_pattern(&t.pat, init),
            (Pat::Struct(_), Some(src)) => self.bind_from(pat, src),
            _ => {
                for id in pat_idents(pat) {
                    // The initializer sees the previous binding of the same
                    // name (`let sql = sql.clone();`).
                    let prev = self.lookup(&id).cloned().map(Box::new);
                    let exprs = init.map(|e| vec![e.clone()]).unwrap_or_default();
                    self.bind(id, Binding::Exprs(exprs, prev, vec![]));
                }
            }
        }
    }

    // ---- classification -------------------------------------------------

    fn classify(&mut self, e: &Expr, role: Role) -> Vec<Problem> {
        self.depth += 1;
        let out = if self.depth > 40 {
            vec![Problem {
                line: line(e.span()),
                msg: "SQL value too deeply nested to trace".into(),
            }]
        } else {
            self.classify_inner(e, role)
        };
        self.depth -= 1;
        out
    }

    fn bad(e: &impl Spanned, msg: impl Into<String>) -> Vec<Problem> {
        vec![Problem {
            line: line(e.span()),
            msg: msg.into(),
        }]
    }

    fn block_int_like(&self, b: &syn::Block, depth: usize) -> bool {
        match b.stmts.last() {
            Some(Stmt::Expr(e, None)) => diverges(e) || self.int_like(e, depth),
            _ => false,
        }
    }

    fn lit_str(&self, s: &syn::LitStr, role: Role) -> Vec<Problem> {
        // Fixed text cannot inject; only Oracle forbids literal values in it.
        if self.dialect() != Dialect::Oracle {
            return vec![];
        }
        if self.mode() == Mode::Fixture && role == Role::Statement {
            return vec![];
        }
        if self.mode() == Mode::Fixture {
            return vec![];
        }
        sql_guard::literal_issues(&s.value())
            .into_iter()
            .map(|i| Problem {
                line: line(s.span()),
                msg: format!(
                    "SQL text contains {} literal {}; bind the value (:n) or, for a fixed constant, allowlist it in sql_guard.rs",
                    i.kind, i.literal
                ),
            })
            .collect()
    }

    fn classify_inner(&mut self, e: &Expr, role: Role) -> Vec<Problem> {
        if self.dialect() != Dialect::Oracle && role == Role::Fragment && self.int_like(e, 0) {
            return vec![];
        }
        match e {
            Expr::Lit(l) => match &l.lit {
                syn::Lit::Str(s) => self.lit_str(s, role),
                syn::Lit::Char(_) => vec![],
                syn::Lit::Int(_) | syn::Lit::Float(_) => Self::bad(
                    e,
                    "numeric literal formatted into SQL; bind it or name it in INT_CONSTS",
                ),
                _ => Self::bad(e, "literal formatted into SQL"),
            },
            Expr::Reference(r) => self.classify(&r.expr, role),
            Expr::Paren(p) => self.classify(&p.expr, role),
            Expr::Group(g) => self.classify(&g.expr, role),
            Expr::Try(t) => self.classify(&t.expr, role),
            Expr::Unary(u) => self.classify(&u.expr, role),
            Expr::Cast(c) => self.classify(&c.expr, role),
            Expr::Path(p) => self.classify_path(e, &p.path, role),
            Expr::Field(f) => {
                let text = e.to_token_stream().to_string().replace(' ', "");
                if self.fl.reg.ident_fields.iter().any(|(file, path, _)| {
                    *file == self.fl.file.rel
                        && (text == *path || text.ends_with(&format!(".{path}")))
                }) {
                    return vec![];
                }
                if let Expr::Path(p) = &*f.base
                    && p.path.is_ident("self")
                {
                    let member = f.member.to_token_stream().to_string();
                    if self.fl.reg.sql_field(&self.fl.file.rel, &member).is_some() {
                        return vec![];
                    }
                    return Self::bad(
                        e,
                        format!(
                            "SQL taken from field `self.{}` cannot be traced; build it with an approved builder at the call",
                            f.member.to_token_stream()
                        ),
                    );
                }
                self.classify(&f.base, role)
            }
            Expr::Index(i) => self.classify(&i.expr, role),
            Expr::Binary(b) => {
                let mut v = self.classify(&b.left, role);
                v.extend(self.classify(&b.right, role));
                v
            }
            Expr::Array(a) => {
                let elems: Vec<Expr> = a.elems.iter().cloned().collect();
                elems.iter().flat_map(|x| self.classify(x, role)).collect()
            }
            Expr::Tuple(t) => {
                // A `(sql, binds)` pair: the SQL is the first element.
                match t.elems.first() {
                    Some(first) => self.classify(first, role),
                    None => vec![],
                }
            }
            Expr::If(i) => {
                let mut v = self.classify_block_tail(&i.then_branch, role);
                if let Some((_, els)) = &i.else_branch {
                    v.extend(self.classify(els, role));
                }
                v
            }
            Expr::Match(m) => {
                let arms: Vec<Expr> = m.arms.iter().map(|a| (*a.body).clone()).collect();
                let pats: Vec<Pat> = m.arms.iter().map(|a| a.pat.clone()).collect();
                let mut v = Vec::new();
                for (p, body) in pats.iter().zip(arms.iter()) {
                    self.scopes.push(HashMap::new());
                    self.bind_from(p, &m.expr);
                    v.extend(self.classify(body, role));
                    self.scopes.pop();
                }
                v
            }
            Expr::Block(b) => self.classify_block_tail(&b.block, role),
            Expr::Unsafe(b) => self.classify_block_tail(&b.block, role),
            Expr::Return(r) => match &r.expr {
                Some(x) => self.classify(x, role),
                None => vec![],
            },
            Expr::Range(r) => {
                let mut v = vec![];
                if let Some(s) = &r.start {
                    v.extend(self.classify(s, Role::Fragment));
                }
                if let Some(s) = &r.end {
                    v.extend(self.classify(s, Role::Fragment));
                }
                v
            }
            Expr::Closure(c) => self.classify(&c.body, role),
            Expr::Call(c) => self.classify_call(e, c, role),
            Expr::MethodCall(m) => self.classify_method(e, m, role),
            Expr::Macro(m) => self.classify_macro(&m.mac, role),
            _ => Self::bad(
                e,
                format!(
                    "cannot trace SQL value `{}`",
                    short(&e.to_token_stream().to_string())
                ),
            ),
        }
    }

    fn classify_block_tail(&mut self, b: &syn::Block, role: Role) -> Vec<Problem> {
        self.scopes.push(HashMap::new());
        let mut out = vec![];
        for (i, st) in b.stmts.iter().enumerate() {
            match st {
                Stmt::Local(l) => {
                    let init = l.init.as_ref().map(|i| (*i.expr).clone());
                    self.bind_pattern(&l.pat, init.as_ref());
                }
                Stmt::Expr(e, None) if i + 1 == b.stmts.len() => {
                    out = self.classify(e, role);
                }
                Stmt::Expr(e, _) => self.note_mutation(e),
                Stmt::Macro(m) => {
                    if let Some(dst) = write_target(&m.mac) {
                        self.contribute(
                            &dst,
                            Expr::Macro(syn::ExprMacro {
                                attrs: vec![],
                                mac: m.mac.clone(),
                            }),
                        );
                    }
                }
                _ => {}
            }
        }
        self.scopes.pop();
        out
    }

    fn classify_path(&mut self, e: &Expr, path: &syn::Path, role: Role) -> Vec<Problem> {
        let name = last_seg(path);
        // `None` carries no text.
        if path.is_ident("None") {
            return vec![];
        }
        if path.segments.len() == 1 && !is_const_name(&name) {
            if let Some(b) = self.lookup(&name).cloned() {
                return self.classify_binding(e, &name, &b, role);
            }
            if self.sql_params.contains(&name) {
                return vec![];
            }
            return Self::bad(
                e,
                format!("`{name}` is not a local SQL value, approved builder or constant"),
            );
        }
        let name = self.canon(&name);
        if self.fl.reg.builder_named(&name).is_some()
            || self.fl.reg.is_ident_fn(&name)
            || self.fl.reg.is_literal_fn(&name)
        {
            // A function item passed by name, e.g. `.map(quote_ident)`.
            return vec![];
        }
        self.classify_const(e, &name, role)
    }

    fn classify_const(&mut self, e: &Expr, name: &str, role: Role) -> Vec<Problem> {
        if self.fl.reg.int_consts.iter().any(|(n, _)| *n == name) {
            return vec![];
        }
        if self.dialect() != Dialect::Oracle {
            // Constants are fixed text or numbers.
            return match self.fl.globals.consts.get(name) {
                Some(_) => vec![],
                None => Self::bad(e, format!("unknown constant `{name}` in SQL")),
            };
        }
        if self.mode() == Mode::Fixture && self.fl.globals.consts.contains_key(name) {
            // Fixture constants are fixed text.
            return vec![];
        }
        match self.fl.globals.consts.get(name).cloned() {
            Some(ConstKind::Str(v, l)) => {
                if self.mode() == Mode::Fixture {
                    return vec![];
                }
                sql_guard::literal_issues(&v)
                    .into_iter()
                    .map(|i| Problem {
                        line: l,
                        msg: format!(
                            "SQL constant `{name}` contains {} literal {}",
                            i.kind, i.literal
                        ),
                    })
                    .collect()
            }
            Some(ConstKind::Int | ConstKind::Other) if role == Role::Fragment => Self::bad(
                e,
                format!(
                    "integer constant `{name}` formatted into SQL; bind it or add it to INT_CONSTS in crates/dse-sqllint/tests/engine/registry.rs with a justification"
                ),
            ),
            Some(_) => vec![],
            None => Self::bad(e, format!("unknown constant `{name}` in SQL")),
        }
    }

    fn classify_binding(&mut self, e: &Expr, name: &str, b: &Binding, role: Role) -> Vec<Problem> {
        match b {
            Binding::Exprs(v, prev, checked) => {
                if self.sql_params.contains(name) {
                    return vec![];
                }
                if v.is_empty() && checked.is_empty() {
                    return Self::bad(e, format!("`{name}` has no traceable value"));
                }
                self.overrides
                    .push((name.to_string(), prev.as_deref().cloned()));
                let mut out: Vec<Problem> = v.iter().flat_map(|x| self.classify(x, role)).collect();
                self.overrides.pop();
                out.extend(checked.iter().cloned());
                out
            }
            Binding::Param(ty) => {
                if self.sql_params.contains(name) {
                    vec![]
                } else if self.dialect() != Dialect::Oracle {
                    Self::bad(
                        e,
                        format!(
                            "runtime value `{name}: {}` formatted into {} SQL; render values with a literal helper (LITERAL_FNS), identifiers with an identifier helper (IDENT_FNS), or register `{}` with sql_params = [\"{name}\"]",
                            ty.replace(' ', ""),
                            self.dialect_name(),
                            self.name
                        ),
                    )
                } else {
                    Self::bad(
                        e,
                        format!(
                            "runtime value `{name}: {}` formatted into SQL; bind it, pass it through an identifier function, or register `{}` with sql_params = [\"{name}\"]",
                            ty.replace(' ', ""),
                            self.name
                        ),
                    )
                }
            }
            Binding::Derived(src) => self.classify(&src.clone(), role),
            Binding::Connection | Binding::Opaque => {
                Self::bad(e, format!("`{name}` has no traceable SQL value"))
            }
        }
    }

    fn classify_call(&mut self, e: &Expr, c: &syn::ExprCall, role: Role) -> Vec<Problem> {
        let Expr::Path(p) = &*c.func else {
            return Self::bad(e, "SQL from a computed function call");
        };
        let name = self.canon(&last_seg(&p.path));
        let reg = self.fl.reg;
        if reg.is_ident_fn(&name) || reg.is_placeholder_fn(&name) || reg.is_literal_fn(&name) {
            return vec![];
        }
        if let Some(b) = reg.builder_named(&name) {
            return self.check_sql_args(b, c.args.iter().collect());
        }
        let segs: Vec<String> = p
            .path
            .segments
            .iter()
            .map(|s| s.ident.to_string())
            .collect();
        let joined = segs.join("::");
        if matches!(
            joined.as_str(),
            "String::new" | "Vec::new" | "Vec::with_capacity" | "String::with_capacity"
        ) {
            return vec![];
        }
        if matches!(
            name.as_str(),
            "Some" | "Ok" | "from" | "Owned" | "Borrowed" | "new" | "once"
        ) && (segs.len() == 1
            || matches!(
                segs[segs.len() - 2].as_str(),
                "String" | "Cow" | "Box" | "Arc" | "Rc" | "iter"
            ))
        {
            let args: Vec<Expr> = c.args.iter().cloned().collect();
            return args.iter().flat_map(|a| self.classify(a, role)).collect();
        }
        Self::bad(
            e,
            format!(
                "`{joined}(..)` is not an approved SQL builder; add it to BUILDERS in crates/dse-sqllint/tests/engine/registry.rs (its body is then checked)"
            ),
        )
    }

    /// Arguments in the SQL positions of a registered builder or sink call.
    fn check_sql_args(&mut self, f: &SqlFn, args: Vec<&Expr>) -> Vec<Problem> {
        if f.sql_params.is_empty() {
            return vec![];
        }
        let Some(params) = self.fl.globals.params_of(f).cloned() else {
            return vec![];
        };
        let mut out = vec![];
        for (i, p) in params.iter().enumerate() {
            if f.sql_params.contains(&p.as_str())
                && let Some(a) = args.get(i)
            {
                let a = (*a).clone();
                out.extend(self.classify(&a, Role::Fragment));
            }
        }
        out
    }

    fn classify_method(&mut self, e: &Expr, m: &syn::ExprMethodCall, role: Role) -> Vec<Problem> {
        let name = self.canon(&m.method.to_string());
        let reg = self.fl.reg;
        if let Some(b) = reg.builder_named(&name) {
            return self.check_sql_args(b, m.args.iter().collect());
        }
        if reg.is_ident_fn(&name) || reg.is_placeholder_fn(&name) || reg.is_literal_fn(&name) {
            return vec![];
        }
        let recv = (*m.receiver).clone();
        let args: Vec<Expr> = m.args.iter().cloned().collect();
        match name.as_str() {
            n if PASSTHROUGH_METHODS.contains(&n) => self.classify(&recv, role),
            "join" | "chain" | "unwrap_or" | "extend" => {
                let mut v = self.classify(&recv, role);
                for a in &args {
                    v.extend(self.classify(a, role));
                }
                v
            }
            "repeat" => self.classify(&recv, role),
            "replace" | "replacen" => {
                let mut v = self.classify(&recv, role);
                if let Some(a) = args.get(1) {
                    v.extend(self.classify(a, Role::Fragment));
                }
                v
            }
            "map" | "flat_map" | "filter_map" | "map_or_else" | "and_then" | "then" => {
                // The values are the closure's results; the receiver only
                // reaches them through the closure parameters.
                match args.last() {
                    Some(f) => self.classify_mapper(f, &recv, role),
                    None => vec![],
                }
            }
            _ => Self::bad(
                e,
                format!(
                    "method `.{name}(..)` on SQL text is not understood by the lint; use an approved builder"
                ),
            ),
        }
    }

    fn classify_mapper(&mut self, f: &Expr, recv: &Expr, role: Role) -> Vec<Problem> {
        match f {
            Expr::Closure(c) => {
                self.scopes.push(HashMap::new());
                for p in &c.inputs {
                    if let Pat::Type(t) = p {
                        self.bind_typed(&t.pat, &t.ty);
                        continue;
                    }
                    for id in pat_idents(p) {
                        self.bind(id, Binding::Derived(Box::new(recv.clone())));
                    }
                }
                let v = self.classify(&c.body, role);
                self.scopes.pop();
                v
            }
            Expr::Path(p) => {
                let name = self.canon(&last_seg(&p.path));
                if self.fl.reg.is_ident_fn(&name)
                    || self.fl.reg.is_literal_fn(&name)
                    || self.fl.reg.builder_named(&name).is_some()
                {
                    vec![]
                } else {
                    Self::bad(f, format!("`{name}` is not an approved SQL builder"))
                }
            }
            _ => Self::bad(f, "untraceable mapper"),
        }
    }

    fn classify_macro(&mut self, mac: &syn::Macro, role: Role) -> Vec<Problem> {
        let name = last_seg(&mac.path);
        match name.as_str() {
            "format" | "format_args" => self.check_format(mac, 0, role),
            "vec" => match mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
                Ok(items) => items.iter().flat_map(|x| self.classify(x, role)).collect(),
                Err(_) => Self::bad(&mac.path, "unparsed vec! in SQL"),
            },
            "concat" => vec![],
            // Compile-time file contents (migrations) are fixed text.
            "include_str" if self.dialect() != Dialect::Oracle => vec![],
            _ => Self::bad(
                &mac.path,
                format!("macro `{name}!` producing SQL is not understood"),
            ),
        }
    }

    /// Check a `format!`-style macro whose format string is argument `fmt_idx`.
    fn check_format(&mut self, mac: &syn::Macro, fmt_idx: usize, role: Role) -> Vec<Problem> {
        let Ok(args) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) else {
            return Self::bad(&mac.path, "unparsed format macro");
        };
        let args: Vec<Expr> = args.into_iter().collect();
        let Some(Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(fmt),
            ..
        })) = args.get(fmt_idx)
        else {
            return Self::bad(&mac.path, "format string is not a literal");
        };
        let fmt_line = line(fmt.span());
        let rest = &args[fmt_idx + 1..];
        let mut positional = vec![];
        let mut named = HashMap::new();
        for a in rest {
            if let Expr::Assign(asg) = a
                && let Expr::Path(p) = &*asg.left
            {
                named.insert(last_seg(&p.path), (*asg.right).clone());
            } else {
                positional.push(a.clone());
            }
        }
        let parsed = parse_format(&fmt.value());
        let mode = self.mode();
        let oracle = self.dialect() == Dialect::Oracle;
        let ddl = sql_guard::is_ddl_or_plsql(&parsed.template);
        let mut out = vec![];
        if !oracle {
            // Fixed text cannot inject; holes are judged below.
        } else if mode == Mode::Product {
            // Quoted holes are judged per hole below.
            for i in sql_guard::literal_issues(&parsed.template)
                .into_iter()
                .filter(|i| i.kind != QUOTED_HOLE)
            {
                out.push(Problem {
                    line: fmt_line,
                    msg: format!(
                        "SQL text contains {} literal {}; bind the value (:n)",
                        i.kind, i.literal
                    ),
                });
            }
        } else if ddl && role == Role::Statement {
            // Fixture DDL and PL/SQL cannot bind and run once per object.
            return vec![];
        }
        let mut next_pos = 0;
        for h in &parsed.holes {
            let arg: Option<Expr> = match &h.arg {
                HoleArg::Next => {
                    let a = positional.get(next_pos).cloned();
                    next_pos += 1;
                    a
                }
                HoleArg::Index(i) => positional.get(*i).cloned(),
                HoleArg::Name(n) => named.get(n).cloned().or_else(|| {
                    Some(Expr::Path(syn::ExprPath {
                        attrs: vec![],
                        qself: None,
                        path: syn::Ident::new(n, fmt.span()).into(),
                    }))
                }),
            };
            let Some(arg) = arg else {
                continue;
            };
            if h.placeholder && oracle {
                // `:{n}` is a bind position; its count is bounded by the bind shape.
                continue;
            }
            if h.in_quotes && !oracle {
                // A value inside quotes skips the literal helper's escaping.
                if self.literal_values(&arg, 0).is_none() && !self.int_like(&arg, 0) {
                    out.push(Problem {
                        line: fmt_line,
                        msg: format!(
                            "value `{}` formatted inside a quoted SQL literal; render it with a literal helper (it adds the quotes and escapes)",
                            short(&arg.to_token_stream().to_string())
                        ),
                    });
                }
                continue;
            }
            if h.in_quotes {
                // Only fixed literals that pass the SQL literal allowlist
                // (format masks) may be formatted inside quotes.
                let ok = self.literal_values(&arg, 0).is_some_and(|vals| {
                    vals.iter()
                        .all(|v| sql_guard::literal_issues(&format!("'{v}'")).is_empty())
                });
                if !ok {
                    out.push(Problem {
                        line: fmt_line,
                        msg: format!(
                            "value `{}` formatted inside a quoted SQL literal; bind it",
                            short(&arg.to_token_stream().to_string())
                        ),
                    });
                }
                continue;
            }
            if mode == Mode::Fixture && h.ident_position {
                continue;
            }
            let problems = self.classify(&arg, Role::Fragment);
            if !problems.is_empty() {
                let what = short(&arg.to_token_stream().to_string());
                for p in problems {
                    out.push(Problem {
                        line: fmt_line.max(1),
                        msg: format!("interpolates `{what}`: {}", p.msg),
                    });
                    let _ = p.line;
                }
            }
        }
        out
    }

    /// The fixed string literals an expression can evaluate to, if any.
    fn literal_values(&self, e: &Expr, depth: usize) -> Option<Vec<String>> {
        if depth > 20 {
            return None;
        }
        let d = depth + 1;
        match e {
            Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Str(s),
                ..
            }) => Some(vec![s.value()]),
            Expr::Reference(r) => self.literal_values(&r.expr, d),
            Expr::Paren(p) => self.literal_values(&p.expr, d),
            Expr::MethodCall(m) if m.method == "repeat" => self.literal_values(&m.receiver, d),
            Expr::Path(p) if p.path.segments.len() == 1 => {
                match self.lookup(&last_seg(&p.path))? {
                    Binding::Exprs(v, _, checked) if checked.is_empty() && !v.is_empty() => {
                        let mut out = vec![];
                        for x in v {
                            out.extend(self.literal_values(x, d)?);
                        }
                        Some(out)
                    }
                    _ => None,
                }
            }
            Expr::If(i) => {
                let mut out = self.block_literal_values(&i.then_branch, d)?;
                out.extend(self.literal_values(&i.else_branch.as_ref()?.1, d)?);
                Some(out)
            }
            Expr::Block(b) => self.block_literal_values(&b.block, d),
            Expr::Match(m) => {
                let mut out = vec![];
                for a in &m.arms {
                    out.extend(self.literal_values(&a.body, d)?);
                }
                Some(out)
            }
            _ => None,
        }
    }

    fn block_literal_values(&self, b: &syn::Block, depth: usize) -> Option<Vec<String>> {
        match b.stmts.as_slice() {
            [Stmt::Expr(e, None)] => self.literal_values(e, depth),
            _ => None,
        }
    }

    // ---- statement walk helpers -----------------------------------------

    /// Record `x.push_str(e)`, `x += e`, `x = e` and `write!(x, ..)` so that
    /// the variable's value includes every piece.
    fn note_mutation(&mut self, e: &Expr) {
        match e {
            Expr::MethodCall(m)
                if matches!(
                    m.method.to_string().as_str(),
                    "push_str" | "push" | "extend" | "insert" | "append"
                ) =>
            {
                if let Some(name) = root_ident(&m.receiver)
                    && let Some(a) = m.args.last()
                {
                    self.contribute(&name, a.clone());
                }
            }
            Expr::Assign(a) => {
                if let Some(name) = root_ident(&a.left) {
                    self.contribute(&name, (*a.right).clone());
                }
            }
            Expr::Binary(b) if matches!(b.op, syn::BinOp::AddAssign(_)) => {
                if let Some(name) = root_ident(&b.left) {
                    self.contribute(&name, (*b.right).clone());
                }
            }
            Expr::Macro(m) => {
                if let Some(dst) = write_target(&m.mac) {
                    self.contribute(&dst, e.clone());
                }
            }
            _ => {}
        }
    }

    fn report(&mut self, problems: Vec<Problem>, prefix: &str) {
        for p in problems {
            self.push_finding(p.line, format!("{prefix}{}", p.msg));
        }
    }

    fn receiver_verified(&self, recv: &Expr) -> bool {
        match recv {
            Expr::Field(f) => {
                let m = f.member.to_token_stream().to_string();
                m.contains("conn")
            }
            _ => match root_ident(recv).and_then(|n| self.lookup(&n).cloned()) {
                Some(Binding::Connection) => true,
                Some(Binding::Param(ty)) => {
                    (ty.contains("Connection") || ty.contains("OracleConn"))
                        && !ty.contains("Pg")
                        && !ty.contains("sqlx")
                }
                Some(Binding::Exprs(v, ..)) => v.iter().any(|x| {
                    let t = x.to_token_stream().to_string();
                    t.contains("oracle") || t.contains("Connection") || t.contains("connect")
                }),
                _ => false,
            },
        }
    }

    fn dialect_name(&self) -> &'static str {
        match self.dialect() {
            Dialect::Oracle => "Oracle",
            Dialect::Doris => "Doris",
            Dialect::Sqlx => "sqlx",
        }
    }

    fn count_call_site(&mut self, l: usize) {
        self.fl.stats.call_sites += 1;
        if std::env::var_os("SQLLINT_DUMP").is_some() {
            eprintln!("call {}:{l}", self.fl.file.rel);
        }
        *self
            .fl
            .stats
            .per_crate
            .entry(self.fl.file.crate_name.clone())
            .or_default() += 1;
    }

    /// Lint a driver call; true when `m` was one.
    fn method_call(&mut self, m: &syn::ExprMethodCall) -> bool {
        let before = self.fl.stats.call_sites;
        match self.dialect() {
            Dialect::Oracle => self.oracle_call(m),
            Dialect::Doris => self.doris_call(m),
            Dialect::Sqlx => self.sqlx_executor_call(m),
        }
        self.fl.stats.call_sites != before
    }

    fn doris_call(&mut self, m: &syn::ExprMethodCall) {
        let name = m.method.to_string();
        let Some(&(_, arity)) = DORIS_SQL_METHODS.iter().find(|(n, _)| *n == name) else {
            return;
        };
        if m.args.len() != arity {
            return;
        }
        if !self.awaited.contains(&(m as *const _ as usize)) {
            // Same-named synchronous calls (the `oracle` crate) are not Doris.
            self.fl.stats.skipped_async += 1;
            return;
        }
        let l = line(m.method.span());
        self.count_call_site(l);
        let sql = m.args.first().unwrap().clone();
        let problems = self.classify(&sql, Role::Statement);
        self.report(problems, &format!("Doris `.{name}(..)` SQL: "));
    }

    /// `pool.execute(sql)`-style calls: SQL text straight to an executor,
    /// without `sqlx::query(..)` and its binds.
    fn sqlx_executor_call(&mut self, m: &syn::ExprMethodCall) {
        let name = m.method.to_string();
        if !SQLX_EXECUTOR_METHODS.contains(&name.as_str()) || m.args.len() != 1 {
            return;
        }
        if !self.awaited.contains(&(m as *const _ as usize)) {
            return;
        }
        if self.is_sqlx_query_chain(&m.receiver, 0) {
            return;
        }
        let arg = m.args.first().unwrap();
        let t = arg.to_token_stream().to_string();
        if [
            "pool",
            "tx",
            "conn",
            "executor",
            "db",
            "transaction",
            "& mut *",
            "self . 0",
        ]
        .iter()
        .any(|k| t.contains(k))
            && !matches!(arg, Expr::Lit(_) | Expr::Macro(_))
        {
            return;
        }
        let l = line(m.method.span());
        self.count_call_site(l);
        let problems = self.classify(arg, Role::Statement);
        self.report(problems, &format!("sqlx executor `.{name}(..)` SQL: "));
    }

    fn is_sqlx_query_chain(&self, e: &Expr, depth: usize) -> bool {
        if depth > 30 {
            return false;
        }
        match e {
            Expr::MethodCall(m) => self.is_sqlx_query_chain(&m.receiver, depth + 1),
            Expr::Call(c) => match &*c.func {
                Expr::Path(p) => {
                    let n = last_seg(&p.path);
                    SQLX_SQL_FNS.contains(&n.as_str())
                }
                _ => false,
            },
            Expr::Paren(p) => self.is_sqlx_query_chain(&p.expr, depth + 1),
            Expr::Reference(r) => self.is_sqlx_query_chain(&r.expr, depth + 1),
            Expr::Path(p) if p.path.segments.len() == 1 => match self.lookup(&last_seg(&p.path)) {
                Some(Binding::Exprs(v, ..)) => {
                    v.iter().any(|x| self.is_sqlx_query_chain(x, depth + 1))
                }
                _ => false,
            },
            _ => false,
        }
    }

    /// `sqlx::query(sql)` and friends.
    fn sqlx_fn_call(&mut self, c: &syn::ExprCall) {
        let Expr::Path(p) = &*c.func else {
            return;
        };
        let name = last_seg(&p.path);
        let qualified =
            p.path.segments.len() >= 2 && p.path.segments.iter().any(|s| s.ident == "sqlx");
        if !qualified || !SQLX_SQL_FNS.contains(&name.as_str()) {
            return;
        }
        let Some(sql) = c.args.first() else {
            return;
        };
        let l = line(p.path.span());
        self.count_call_site(l);
        let problems = self.classify(sql, Role::Statement);
        self.report(problems, &format!("`sqlx::{name}(..)` SQL: "));
    }

    fn oracle_call(&mut self, m: &syn::ExprMethodCall) {
        let name = m.method.to_string();
        let Some(&(_, arity)) = ORACLE_SQL_METHODS.iter().find(|(n, _)| *n == name) else {
            return;
        };
        if m.args.len() != arity {
            return;
        }
        if self.awaited.contains(&(m as *const _ as usize)) {
            self.fl.stats.skipped_async += 1;
            return;
        }
        let recv_text = m.receiver.to_token_stream().to_string();
        if recv_text.contains("sqlx") {
            self.fl.stats.skipped_async += 1;
            return;
        }
        self.fl.stats.call_sites += 1;
        if std::env::var_os("SQLLINT_DUMP").is_some() {
            eprintln!("call {}:{}", self.fl.file.rel, line(m.method.span()));
        }
        *self
            .fl
            .stats
            .per_crate
            .entry(self.fl.file.crate_name.clone())
            .or_default() += 1;
        if self.receiver_verified(&m.receiver) {
            self.fl.stats.verified_receivers += 1;
        }
        // Product SQL must pass the runtime guard (`OracleConn`), not a raw
        // `oracle::Connection`.
        if self.mode() == Mode::Product
            && let Some(Binding::Param(ty)) =
                root_ident(&m.receiver).and_then(|n| self.lookup(&n).cloned())
            && ty.contains("Connection")
            && !ty.contains("OracleConn")
        {
            let l = line(m.method.span());
            self.push_finding(
                l,
                format!(
                    "Oracle `.{name}(..)` on a raw `{}` bypasses the runtime literal guard; take `&OracleConn<'_>`",
                    ty.replace(' ', "")
                ),
            );
        }
        let sql = m.args.first().unwrap().clone();
        let problems = self.classify(&sql, Role::Statement);
        self.report(problems, &format!("Oracle `.{name}(..)` SQL: "));
    }

    fn sink_call(&mut self, name: &str, args: Vec<&Expr>) {
        let reg = self.fl.reg;
        let Some(f) = reg.sink_named(name) else {
            return;
        };
        let Some(params) = self.fl.globals.params_of(f).cloned() else {
            return;
        };
        if params.len() != args.len() {
            return;
        }
        self.fl.stats.sink_calls += 1;
        for (i, p) in params.iter().enumerate() {
            if f.sql_params.contains(&p.as_str())
                && let Some(a) = args.get(i)
            {
                let a = (*a).clone();
                let problems = self.classify(&a, Role::Statement);
                self.report(problems, &format!("SQL passed to `{name}`: "));
            }
        }
    }

    fn builder_macro(&mut self, mac: &syn::Macro) {
        let name = last_seg(&mac.path);
        let problems = match name.as_str() {
            "format" | "format_args" => self.check_format(mac, 0, Role::Fragment),
            "write" | "writeln" => self.check_format(mac, 1, Role::Fragment),
            _ => return,
        };
        self.report(problems, "SQL builder: ");
    }
}

fn root_ident(e: &Expr) -> Option<String> {
    match e {
        Expr::Path(p) if p.path.segments.len() == 1 => Some(last_seg(&p.path)),
        Expr::MethodCall(m) => root_ident(&m.receiver),
        Expr::Field(f) => root_ident(&f.base),
        Expr::Reference(r) => root_ident(&r.expr),
        Expr::Unary(u) => root_ident(&u.expr),
        Expr::Paren(p) => root_ident(&p.expr),
        Expr::Index(i) => root_ident(&i.expr),
        Expr::Try(t) => root_ident(&t.expr),
        _ => None,
    }
}

fn write_target(mac: &syn::Macro) -> Option<String> {
    let name = last_seg(&mac.path);
    if name != "write" && name != "writeln" {
        return None;
    }
    let args = mac
        .parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated)
        .ok()?;
    root_ident(args.first()?)
}

fn short(s: &str) -> String {
    let s = s.replace(" . ", ".").replace(" (", "(").replace("& ", "&");
    if s.chars().count() > 60 {
        format!("{}…", s.chars().take(60).collect::<String>())
    } else {
        s
    }
}

impl<'ast> Visit<'ast> for FnCx<'_, '_> {
    fn visit_block(&mut self, b: &'ast syn::Block) {
        self.scopes.push(HashMap::new());
        for st in &b.stmts {
            self.visit_stmt(st);
            match st {
                Stmt::Expr(e, _) => self.note_mutation(e),
                Stmt::Macro(m) => {
                    if let Some(dst) = write_target(&m.mac) {
                        self.contribute(
                            &dst,
                            Expr::Macro(syn::ExprMacro {
                                attrs: vec![],
                                mac: m.mac.clone(),
                            }),
                        );
                    }
                }
                _ => {}
            }
        }
        self.scopes.pop();
    }

    fn visit_local(&mut self, l: &'ast syn::Local) {
        if let Some(init) = &l.init {
            self.visit_expr(&init.expr);
            if let Some((_, d)) = &init.diverge {
                self.visit_expr(d);
            }
        }
        let init = l.init.as_ref().map(|i| (*i.expr).clone());
        self.bind_pattern(&l.pat, init.as_ref());
    }

    fn visit_item(&mut self, i: &'ast syn::Item) {
        // Nested items are linted as separate functions.
        match i {
            syn::Item::Fn(f) => {
                let f = f.clone();
                self.fl
                    .with_attrs(&f.attrs, |s| s.function(&f.sig, &f.block, None));
            }
            syn::Item::Const(_) | syn::Item::Static(_) | syn::Item::Mod(_) | syn::Item::Impl(_) => {
                self.fl.item(i);
            }
            _ => {}
        }
    }

    fn visit_expr_for_loop(&mut self, f: &'ast syn::ExprForLoop) {
        self.visit_expr(&f.expr);
        self.scopes.push(HashMap::new());
        // `for (value, op) in [(lo, ">="), (hi, "<")]`: bind each name to its
        // column of the array.
        if let (Pat::Tuple(pt), Expr::Array(arr)) = (&*f.pat, &*f.expr) {
            let cols: Option<Vec<Vec<Expr>>> = (0..pt.elems.len())
                .map(|k| {
                    arr.elems
                        .iter()
                        .map(|el| match el {
                            Expr::Tuple(t) if t.elems.len() == pt.elems.len() => {
                                Some(t.elems[k].clone())
                            }
                            _ => None,
                        })
                        .collect()
                })
                .collect();
            if let Some(cols) = cols {
                for (p, col) in pt.elems.iter().zip(cols) {
                    for id in pat_idents(p) {
                        self.bind(id, Binding::Exprs(col.clone(), None, vec![]));
                    }
                }
                self.visit_block(&f.body);
                self.scopes.pop();
                return;
            }
        }
        self.bind_from(&f.pat, &f.expr);
        self.visit_block(&f.body);
        self.scopes.pop();
    }

    fn visit_expr_if(&mut self, i: &'ast syn::ExprIf) {
        self.scopes.push(HashMap::new());
        if let Expr::Let(l) = &*i.cond {
            self.visit_expr(&l.expr);
            self.bind_from(&l.pat, &l.expr);
        } else {
            self.visit_expr(&i.cond);
        }
        self.visit_block(&i.then_branch);
        self.scopes.pop();
        if let Some((_, e)) = &i.else_branch {
            self.visit_expr(e);
        }
    }

    fn visit_expr_while(&mut self, w: &'ast syn::ExprWhile) {
        self.scopes.push(HashMap::new());
        if let Expr::Let(l) = &*w.cond {
            self.visit_expr(&l.expr);
            self.bind_from(&l.pat, &l.expr);
        } else {
            self.visit_expr(&w.cond);
        }
        self.visit_block(&w.body);
        self.scopes.pop();
    }

    fn visit_arm(&mut self, a: &'ast syn::Arm) {
        self.scopes.push(HashMap::new());
        for id in pat_idents(&a.pat) {
            self.bind(id, Binding::Opaque);
        }
        if let Some((_, g)) = &a.guard {
            self.visit_expr(g);
        }
        self.visit_expr(&a.body);
        self.scopes.pop();
    }

    fn visit_expr_match(&mut self, m: &'ast syn::ExprMatch) {
        self.visit_expr(&m.expr);
        for a in &m.arms {
            self.scopes.push(HashMap::new());
            self.bind_from(&a.pat, &m.expr);
            if let Some((_, g)) = &a.guard {
                self.visit_expr(g);
            }
            self.visit_expr(&a.body);
            self.scopes.pop();
        }
    }

    fn visit_expr_closure(&mut self, c: &'ast syn::ExprClosure) {
        // Parameters are bound by the enclosing method call when known.
        self.scopes.push(HashMap::new());
        for p in &c.inputs {
            if let Pat::Type(t) = p {
                self.bind_typed(&t.pat, &t.ty);
                continue;
            }
            for id in pat_idents(p) {
                self.bind(id, Binding::Opaque);
            }
        }
        self.visit_expr(&c.body);
        self.scopes.pop();
    }

    fn visit_expr_struct(&mut self, st: &'ast syn::ExprStruct) {
        // Registered SQL fields must be initialized with traceable SQL.
        for fv in &st.fields {
            let member = fv.member.to_token_stream().to_string();
            if self.fl.reg.sql_field(&self.fl.file.rel, &member).is_some() {
                let p = self.classify(&fv.expr, Role::Fragment);
                self.report(p, &format!("SQL field `{member}`: "));
            }
        }
        visit::visit_expr_struct(self, st);
    }

    fn visit_expr_await(&mut self, a: &'ast syn::ExprAwait) {
        if let Expr::MethodCall(m) = &*a.base {
            self.awaited.insert(m as *const _ as usize);
        }
        if let Expr::Call(c) = &*a.base {
            self.awaited.insert(c as *const _ as usize);
        }
        visit::visit_expr_await(self, a);
    }

    fn visit_expr_call(&mut self, c: &'ast syn::ExprCall) {
        let mut excluded = false;
        if let Expr::Path(p) = &*c.func {
            let name = last_seg(&p.path);
            if self.dialect() != Dialect::Doris || self.awaited.contains(&(c as *const _ as usize))
            {
                self.sink_call(&name, c.args.iter().collect());
            }
            if self.dialect() == Dialect::Sqlx {
                self.sqlx_fn_call(c);
            }
            excluded = excluded_call(&p.path);
        }
        if excluded {
            self.excluded += 1;
        }
        visit::visit_expr_call(self, c);
        if excluded {
            self.excluded -= 1;
        }
    }

    fn visit_expr_method_call(&mut self, m: &'ast syn::ExprMethodCall) {
        let name = m.method.to_string();
        let driver = self.method_call(m);
        let awaited = self.awaited.contains(&(m as *const _ as usize));
        match self.dialect() {
            Dialect::Oracle => self.sink_call(&name, m.args.iter().collect()),
            // Doris wrappers are async; same-named sync calls are other APIs.
            Dialect::Doris if !driver && awaited => self.sink_call(&name, m.args.iter().collect()),
            Dialect::Sqlx if !driver => self.sink_call(&name, m.args.iter().collect()),
            _ => {}
        }
        if self.builder && self.excluded == 0 && name == "push_str" {
            let a = m.args[0].clone();
            let p = self.classify(&a, Role::Fragment);
            self.report(p, "SQL builder push_str: ");
        }
        self.visit_expr(&m.receiver);
        let excluded = EXCLUDED_METHODS.contains(&name.as_str());
        if excluded {
            self.excluded += 1;
        }
        let conn_closure = matches!(
            name.as_str(),
            "spawn" | "run" | "run_timed" | "run_blocking" | "with_conn" | "blocking"
        );
        for a in &m.args {
            if let Expr::Closure(c) = a {
                self.scopes.push(HashMap::new());
                for p in &c.inputs {
                    if !conn_closure && let Pat::Type(t) = p {
                        self.bind_typed(&t.pat, &t.ty);
                        continue;
                    }
                    for id in pat_idents(p) {
                        let b = if conn_closure {
                            Binding::Connection
                        } else {
                            Binding::Derived(m.receiver.clone())
                        };
                        self.bind(id, b);
                    }
                }
                self.visit_expr(&c.body);
                self.scopes.pop();
            } else {
                self.visit_expr(a);
            }
        }
        if excluded {
            self.excluded -= 1;
        }
    }

    fn visit_expr_lit(&mut self, l: &'ast syn::ExprLit) {
        if self.builder
            && self.excluded == 0
            && self.mode() == Mode::Product
            && let syn::Lit::Str(s) = &l.lit
        {
            let p = self.lit_str(s, Role::Fragment);
            self.report(p, "SQL builder literal: ");
        }
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        let name = last_seg(&mac.path);
        let excluded = EXCLUDED_MACROS.contains(&name.as_str());
        if self.builder && self.excluded == 0 && !excluded {
            self.builder_macro(mac);
        }
        // Visit expressions inside macro bodies (assertions, vec!, format!).
        if let Ok(args) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
            if excluded {
                self.excluded += 1;
            }
            let builder = self.builder;
            // Format arguments are checked by `builder_macro`; do not re-check
            // their string literals as standalone SQL.
            if matches!(
                name.as_str(),
                "format" | "format_args" | "write" | "writeln"
            ) {
                self.builder = false;
            }
            for a in &args {
                self.visit_expr(a);
            }
            self.builder = builder;
            if excluded {
                self.excluded -= 1;
            }
        } else {
            let t = mac.tokens.to_string();
            if self.dialect() == Dialect::Oracle
                && ORACLE_SQL_METHODS
                    .iter()
                    .any(|(m, _)| t.contains(&format!(". {m} (")))
            {
                self.push_finding(
                    line(mac.path.span()),
                    format!("macro `{name}!` with a possible Oracle call could not be parsed"),
                );
            }
        }
    }
}

// ---- format string parsing ----------------------------------------------

#[derive(Debug, Clone)]
enum HoleArg {
    Next,
    Index(usize),
    Name(String),
}

#[derive(Debug, Clone)]
struct Hole {
    arg: HoleArg,
    /// Directly after `:` — a bind placeholder number or name.
    placeholder: bool,
    /// Inside a quoted SQL literal.
    in_quotes: bool,
    /// Where SQL expects an identifier (after FROM/INTO/TABLE/., before ., or
    /// glued to identifier characters).
    ident_position: bool,
}

struct ParsedFormat {
    /// Format string with each hole replaced by [`HOLE`].
    template: String,
    holes: Vec<Hole>,
}

const IDENT_KEYWORDS: &[&str] = &[
    "FROM",
    "INTO",
    "TABLE",
    "JOIN",
    "UPDATE",
    "TO",
    "ON",
    "USER",
    "VIEW",
    "INDEX",
    "TRIGGER",
    "SEQUENCE",
    "SYNONYM",
    "PROCEDURE",
    "EXISTS",
    "TABNAME",
    "OWNNAME",
];

fn parse_format(fmt: &str) -> ParsedFormat {
    let chars: Vec<char> = fmt.chars().collect();
    let mut template = String::new();
    let mut holes = vec![];
    let mut i = 0;
    let mut in_quotes = false;
    while i < chars.len() {
        let c = chars[i];
        if c == '{' && chars.get(i + 1) == Some(&'{') {
            template.push('{');
            i += 2;
            continue;
        }
        if c == '}' && chars.get(i + 1) == Some(&'}') {
            template.push('}');
            i += 2;
            continue;
        }
        if c == '{' {
            let start = i + 1;
            let mut j = start;
            while j < chars.len() && chars[j] != '}' {
                j += 1;
            }
            let inner: String = chars[start..j].iter().collect();
            let arg_s = inner.split(':').next().unwrap_or("").trim().to_string();
            let arg = if arg_s.is_empty() {
                HoleArg::Next
            } else if let Ok(n) = arg_s.parse() {
                HoleArg::Index(n)
            } else {
                HoleArg::Name(arg_s)
            };
            let prev = template.chars().last();
            let next = chars.get(j + 1).copied();
            let glued = prev.is_some_and(|p| p.is_ascii_alphanumeric() || p == '_' || p == '.')
                || next.is_some_and(|n| n.is_ascii_alphanumeric() || n == '_' || n == '.');
            let prev_word: String = {
                let t = template.trim_end();
                let w: String = t
                    .chars()
                    .rev()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                w.chars().rev().collect::<String>().to_ascii_uppercase()
            };
            holes.push(Hole {
                arg,
                placeholder: prev == Some(':'),
                in_quotes,
                ident_position: !in_quotes
                    && (glued || IDENT_KEYWORDS.contains(&prev_word.as_str())),
            });
            template.push(HOLE);
            i = j + 1;
            continue;
        }
        if c == '\'' {
            in_quotes = !in_quotes;
        }
        template.push(c);
        i += 1;
    }
    ParsedFormat { template, holes }
}

// ---- allowlist ------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowEntry {
    pub file: String,
    pub function: String,
    pub reason: String,
    /// Optional substring the finding message must contain.
    pub contains: Option<String>,
}

/// Parse `[[allow]]` tables with `key = "value"` lines (TOML subset).
pub fn parse_allowlist(text: &str) -> Result<Vec<AllowEntry>, String> {
    let mut out = vec![];
    let mut cur: Option<HashMap<String, String>> = None;
    let finish = |m: HashMap<String, String>, out: &mut Vec<AllowEntry>| -> Result<(), String> {
        let get = |k: &str| {
            m.get(k)
                .cloned()
                .ok_or(format!("allowlist entry missing `{k}`"))
        };
        let e = AllowEntry {
            file: get("file")?,
            function: get("function")?,
            reason: get("reason")?,
            contains: m.get("contains").cloned(),
        };
        if e.function == "*" && e.contains.is_none() {
            return Err(format!(
                "allowlist entry {}::* (whole file) must set `contains`",
                e.file
            ));
        }
        if e.reason.trim().len() < 10 {
            return Err(format!(
                "allowlist entry {}::{} needs a real reason",
                e.file, e.function
            ));
        }
        out.push(e);
        Ok(())
    };
    for (n, raw) in text.lines().enumerate() {
        let l = raw.trim();
        if l.is_empty() || l.starts_with('#') {
            continue;
        }
        if l == "[[allow]]" {
            if let Some(m) = cur.take() {
                finish(m, &mut out)?;
            }
            cur = Some(HashMap::new());
            continue;
        }
        let Some((k, v)) = l.split_once('=') else {
            return Err(format!(
                "allowlist.toml:{}: expected key = \"value\"",
                n + 1
            ));
        };
        let v = v.trim();
        let Some(v) = v.strip_prefix('"').and_then(|v| v.strip_suffix('"')) else {
            return Err(format!(
                "allowlist.toml:{}: value must be a quoted string",
                n + 1
            ));
        };
        let Some(m) = cur.as_mut() else {
            return Err(format!("allowlist.toml:{}: key outside [[allow]]", n + 1));
        };
        m.insert(k.trim().to_string(), v.replace("\\\"", "\""));
    }
    if let Some(m) = cur.take() {
        finish(m, &mut out)?;
    }
    Ok(out)
}

impl AllowEntry {
    pub fn matches(&self, f: &Finding) -> bool {
        f.file == self.file
            && (self.function == "*" || f.function == self.function)
            && self.contains.as_ref().is_none_or(|c| f.message.contains(c))
    }
}
