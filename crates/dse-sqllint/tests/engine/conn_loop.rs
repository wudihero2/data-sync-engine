//! Tier 0 guard: live tests must not open Oracle connections (or check out a fresh
//! connection without reuse) inside a loop body.
//!
//! Scans every Rust file under `crates/*/tests/` in crates depending on `oracle`.
//! Flags direct calls (`owner_conn`, `owner_connect`, `oracle_connect`, `oracle_owner`,
//! `connect_oracle_owner`, `Connection::connect`, `make_client`, `.checkout()`),
//! local closures that capture such calls, and same-file helper functions that call them,
//! whenever invoked inside `loop`, `while`, or `for`.

use super::{Finding, SourceFile};
use std::collections::{HashMap, HashSet};
use syn::spanned::Spanned;
use syn::visit::{self, Visit};
use syn::{Expr, ImplItem, ImplItemFn, Item, ItemFn, Pat, Stmt};

/// Free / associated function names that open an Oracle connection or client.
const CONNECT_FNS: &[&str] = &[
    "owner_conn",
    "owner_connect",
    "oracle_connect",
    "oracle_owner",
    "connect_oracle_owner",
    "make_client",
];

/// Method names that open or check out a connection when called per iteration.
const CONNECT_METHODS: &[&str] = &["checkout", "connect"];

/// Explicit, reviewed exceptions where a loop legitimately opens bounded connections
/// (e.g., spawning a small fixed pool of background writer threads, retrying initial
/// connect until `Ok` + `break`, or testing two distinct session timezones).
/// Every entry must match at least one finding; unused entries fail the test.
pub struct LoopConnAllow {
    pub file: &'static str,
    pub function: &'static str,
    /// Optional substring that must appear in the finding message, keeping the exception
    /// scoped to one specific call site rather than the entire enclosing function.
    pub contains: Option<&'static str>,
    pub reason: &'static str,
}

pub const ALLOWLIST: &[LoopConnAllow] = &[
    LoopConnAllow {
        file: "crates/dse-pipeline/tests/e2e_it.rs",
        function: "start_writers_with_gate",
        contains: None,
        reason: "spawns a fixed number of background writer threads, each holding one connection for its lifetime",
    },
    LoopConnAllow {
        file: "crates/dse-source-oracle/tests/time_capture_it.rs",
        function: "time_capture_ltz_bounds_select_the_same_rows_across_dst",
        contains: None,
        reason: "iterates a 2-element fixed array of session timezones, each requiring a client/session with that timezone",
    },
    LoopConnAllow {
        file: "crates/dse-systest/tests/drill/drill.rs",
        function: "spawn_load_threads",
        contains: None,
        reason: "spawns a fixed number of background load threads, each holding its own connection for the drill",
    },
    LoopConnAllow {
        file: "crates/dse-systest/tests/scale_it.rs",
        function: "create_oracle_scale_tables",
        contains: None,
        reason: "spawns up to 4 DDL worker threads, each opening one connection for its batch",
    },
    LoopConnAllow {
        file: "crates/dse-systest/tests/scale_it.rs",
        function: "drop_oracle_scale_tables",
        contains: None,
        reason: "spawns up to 4 cleanup worker threads, each opening one connection for its batch",
    },
    LoopConnAllow {
        file: "crates/dse-systest/tests/scale_it.rs",
        function: "spawn_scale_writers",
        contains: None,
        reason: "spawns fixed writer threads with initial connect retry loop that breaks on Ok",
    },
    LoopConnAllow {
        file: "crates/dse-systest/tests/tc_soak_it.rs",
        function: "spawn_oracle_workload",
        contains: None,
        reason: "spawns fixed background writer tasks, each holding one connection for the soak",
    },
    LoopConnAllow {
        file: "crates/dse-systest/tests/tc_soak_it.rs",
        function: "run_real_dse_soak",
        contains: Some("ChaosHooks::simulate_oracle_connection_drop"),
        reason: "one-shot chaos hook gated by `if !dropped_oracle` that intentionally drops and reconnects a session once",
    },
];

fn direct_connect_call(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Call(call) => {
            if let Expr::Path(p) = &*call.func {
                let segs: Vec<String> = p
                    .path
                    .segments
                    .iter()
                    .map(|s| s.ident.to_string())
                    .collect();
                let last = segs.last().map(String::as_str).unwrap_or("");
                if CONNECT_FNS.contains(&last) {
                    return Some(segs.join("::"));
                }
                if last == "connect"
                    && segs.len() >= 2
                    && matches!(
                        segs[segs.len() - 2].as_str(),
                        "Connection" | "OracleEngineSource"
                    )
                {
                    return Some(segs.join("::"));
                }
                if last == "connect_with_pool"
                    && segs.len() >= 2
                    && segs[segs.len() - 2] == "OracleEngineSource"
                {
                    return Some(segs.join("::"));
                }
                if last == "new" && segs.len() >= 2 && segs[segs.len() - 2] == "OracleConnector" {
                    return Some(segs.join("::"));
                }
            }
            None
        }
        Expr::MethodCall(mc) => {
            let name = mc.method.to_string();
            if CONNECT_METHODS.contains(&name.as_str()) {
                return Some(format!(".{name}()"));
            }
            None
        }
        _ => None,
    }
}

/// Collect direct connect calls and called local function/method names inside a block.
struct CallCollector {
    direct: Vec<String>,
    called_fns: HashSet<String>,
}

impl<'ast> Visit<'ast> for CallCollector {
    fn visit_expr(&mut self, e: &'ast Expr) {
        if let Some(hit) = direct_connect_call(e) {
            self.direct.push(hit);
        }
        match e {
            Expr::Call(call) => {
                if let Expr::Path(p) = &*call.func
                    && let Some(seg) = p.path.segments.last()
                {
                    self.called_fns.insert(seg.ident.to_string());
                }
            }
            Expr::MethodCall(mc) => {
                self.called_fns.insert(mc.method.to_string());
            }
            _ => {}
        }
        visit::visit_expr(self, e);
    }
}

struct HelperMaps {
    /// Free functions in this file that transitively open an Oracle connection.
    free: HashMap<String, String>,
    /// Inherent `&self` methods in this file that transitively open an Oracle connection.
    methods: HashMap<String, String>,
}

/// Collect all functions and methods in a file, then compute which ones transitively
/// call a connect function.
fn connecting_helpers(file: &syn::File) -> HelperMaps {
    let mut free_direct: HashMap<String, String> = HashMap::new();
    let mut method_direct: HashMap<String, String> = HashMap::new();
    let mut free_edges: HashMap<String, HashSet<String>> = HashMap::new();
    let mut method_edges: HashMap<String, HashSet<String>> = HashMap::new();

    fn record_fn(
        name: String,
        block: &syn::Block,
        direct_map: &mut HashMap<String, String>,
        edges: &mut HashMap<String, HashSet<String>>,
    ) {
        let mut c = CallCollector {
            direct: Vec::new(),
            called_fns: HashSet::new(),
        };
        c.visit_block(block);
        if let Some(first) = c.direct.into_iter().next() {
            direct_map.entry(name.clone()).or_insert(first);
        }
        edges.entry(name).or_default().extend(c.called_fns);
    }

    fn walk_items(
        items: &[Item],
        free_direct: &mut HashMap<String, String>,
        method_direct: &mut HashMap<String, String>,
        free_edges: &mut HashMap<String, HashSet<String>>,
        method_edges: &mut HashMap<String, HashSet<String>>,
    ) {
        for item in items {
            match item {
                Item::Fn(f) => {
                    record_fn(f.sig.ident.to_string(), &f.block, free_direct, free_edges);
                }
                Item::Impl(imp) => {
                    // Ignore trait impls like `Drop::drop` so `drop(x)` is never confused with them.
                    if imp.trait_.is_some() {
                        continue;
                    }
                    for ii in &imp.items {
                        if let ImplItem::Fn(f) = ii {
                            let has_self = f
                                .sig
                                .inputs
                                .first()
                                .is_some_and(|a| matches!(a, syn::FnArg::Receiver(_)));
                            if has_self {
                                record_fn(
                                    f.sig.ident.to_string(),
                                    &f.block,
                                    method_direct,
                                    method_edges,
                                );
                            } else {
                                record_fn(
                                    f.sig.ident.to_string(),
                                    &f.block,
                                    free_direct,
                                    free_edges,
                                );
                            }
                        }
                    }
                }
                Item::Mod(m) => {
                    if let Some((_, inner)) = &m.content {
                        walk_items(inner, free_direct, method_direct, free_edges, method_edges);
                    }
                }
                _ => {}
            }
        }
    }

    walk_items(
        &file.items,
        &mut free_direct,
        &mut method_direct,
        &mut free_edges,
        &mut method_edges,
    );

    // Fixed-point propagation across both free functions and methods.
    let mut free = free_direct;
    let mut methods = method_direct;
    loop {
        let mut changed = false;
        for (caller, callees) in &free_edges {
            if free.contains_key(caller) {
                continue;
            }
            for callee in callees {
                if let Some(via) = free.get(callee).or_else(|| methods.get(callee)).cloned() {
                    free.insert(caller.clone(), format!("{callee} -> {via}"));
                    changed = true;
                    break;
                }
            }
        }
        for (caller, callees) in &method_edges {
            if methods.contains_key(caller) {
                continue;
            }
            for callee in callees {
                if let Some(via) = free.get(callee).or_else(|| methods.get(callee)).cloned() {
                    methods.insert(caller.clone(), format!("{callee} -> {via}"));
                    changed = true;
                    break;
                }
            }
        }
        if !changed {
            break;
        }
    }
    HelperMaps { free, methods }
}

struct LoopVisitor<'a> {
    file_rel: &'a str,
    fn_name: &'a str,
    helpers: &'a HelperMaps,
    /// Local closure bindings whose body contains a connect call: var_name -> reason.
    connecting_closures: HashMap<String, String>,
    loop_depth: usize,
    findings: Vec<Finding>,
}

impl<'a> LoopVisitor<'a> {
    fn check_expr_is_connect(&self, e: &Expr) -> Option<String> {
        if let Some(hit) = direct_connect_call(e) {
            return Some(format!(
                "opens an Oracle connection (`{hit}`) inside a loop; open one connection before the loop and reuse it"
            ));
        }
        match e {
            Expr::Call(call) => {
                if let Expr::Path(p) = &*call.func
                    && let Some(last_seg) = p.path.segments.last()
                {
                    let ident = last_seg.ident.to_string();
                    if p.path.segments.len() == 1
                        && let Some(via) = self.connecting_closures.get(&ident)
                    {
                        return Some(format!(
                            "calls closure `{ident}` (which opens an Oracle connection via `{via}`) inside a loop; reuse one connection"
                        ));
                    }
                    let is_generic_assoc = p.path.segments.len() > 1
                        && matches!(
                            ident.as_str(),
                            "new" | "default" | "from" | "clone" | "open" | "run"
                        );
                    if ident != self.fn_name
                        && ident != "drop"
                        && !is_generic_assoc
                        && let Some(via) = self.helpers.free.get(&ident)
                    {
                        let display = p
                            .path
                            .segments
                            .iter()
                            .map(|s| s.ident.to_string())
                            .collect::<Vec<_>>()
                            .join("::");
                        return Some(format!(
                            "calls helper `{display}` (which opens an Oracle connection via `{via}`) inside a loop; pass a reused connection"
                        ));
                    }
                }
            }
            Expr::MethodCall(mc) => {
                let name = mc.method.to_string();
                if name != self.fn_name
                    && let Some(via) = self.helpers.methods.get(&name)
                {
                    // Avoid false positives on std/library methods with generic names like `open`/`new`/`run`.
                    if !matches!(name.as_str(), "new" | "open" | "run" | "drop" | "default") {
                        return Some(format!(
                            "calls method `.{name}()` (which opens an Oracle connection via `{via}`) inside a loop; reuse one connection"
                        ));
                    }
                }
            }
            _ => {}
        }
        None
    }
}

impl<'ast> Visit<'ast> for LoopVisitor<'_> {
    fn visit_stmt(&mut self, stmt: &'ast Stmt) {
        if let Stmt::Local(local) = stmt
            && let Some(init) = &local.init
            && matches!(&*init.expr, Expr::Closure(_))
            && let Pat::Ident(pi) = &local.pat
        {
            let mut c = CallCollector {
                direct: Vec::new(),
                called_fns: HashSet::new(),
            };
            c.visit_expr(&init.expr);
            let reason = c.direct.into_iter().next().or_else(|| {
                c.called_fns.iter().find_map(|f| {
                    self.helpers
                        .free
                        .get(f)
                        .or_else(|| self.helpers.methods.get(f))
                        .map(|v| format!("{f} -> {v}"))
                })
            });
            if let Some(via) = reason {
                self.connecting_closures.insert(pi.ident.to_string(), via);
            }
        }
        visit::visit_stmt(self, stmt);
    }

    fn visit_expr(&mut self, e: &'ast Expr) {
        match e {
            Expr::Loop(l) => {
                self.loop_depth += 1;
                visit::visit_expr_loop(self, l);
                self.loop_depth -= 1;
                return;
            }
            Expr::While(w) => {
                self.loop_depth += 1;
                visit::visit_expr_while(self, w);
                self.loop_depth -= 1;
                return;
            }
            Expr::ForLoop(f) => {
                // Visit the iterator expression outside the loop body, then the body inside.
                self.visit_expr(&f.expr);
                self.loop_depth += 1;
                self.visit_block(&f.body);
                self.loop_depth -= 1;
                return;
            }
            _ => {}
        }
        if self.loop_depth > 0
            && let Some(msg) = self.check_expr_is_connect(e)
        {
            self.findings.push(Finding {
                file: self.file_rel.to_string(),
                line: e.span().start().line,
                function: self.fn_name.to_string(),
                message: msg,
            });
        }
        visit::visit_expr(self, e);
    }
}

fn lint_fn_block(
    file_rel: &str,
    fn_name: &str,
    block: &syn::Block,
    helpers: &HelperMaps,
    out: &mut Vec<Finding>,
) {
    let mut v = LoopVisitor {
        file_rel,
        fn_name,
        helpers,
        connecting_closures: HashMap::new(),
        loop_depth: 0,
        findings: Vec::new(),
    };
    v.visit_block(block);
    out.extend(v.findings);
}

fn walk_items_for_findings(
    file_rel: &str,
    items: &[Item],
    helpers: &HelperMaps,
    out: &mut Vec<Finding>,
) {
    for item in items {
        match item {
            Item::Fn(ItemFn { sig, block, .. }) => {
                lint_fn_block(file_rel, &sig.ident.to_string(), block, helpers, out);
            }
            Item::Impl(imp) => {
                for ii in &imp.items {
                    if let ImplItem::Fn(ImplItemFn { sig, block, .. }) = ii {
                        lint_fn_block(file_rel, &sig.ident.to_string(), block, helpers, out);
                    }
                }
            }
            Item::Mod(m) => {
                if let Some((_, inner)) = &m.content {
                    walk_items_for_findings(file_rel, inner, helpers, out);
                }
            }
            _ => {}
        }
    }
}

/// Lint a single parsed file for Oracle connections opened inside loops.
pub fn lint_file(file: &SourceFile) -> Vec<Finding> {
    let helpers = connecting_helpers(&file.ast);
    let mut out = Vec::new();
    walk_items_for_findings(&file.rel, &file.ast.items, &helpers, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::parse_source;

    #[test]
    fn catches_assoc_helpers_method_connect_and_source_constructors_in_loops() {
        let src = r#"
            struct Fx;
            impl Fx {
                fn open_owner() {
                    let _c = owner_conn(&env);
                }
            }
            fn poll_assoc() {
                loop {
                    Fx::open_owner();
                }
            }
            fn poll_method_connect() {
                while active() {
                    let _c = connector.connect();
                }
            }
            fn poll_engine_source() {
                for _ in 0..3 {
                    let _s = OracleEngineSource::connect(cfg, secrets);
                }
            }
            fn poll_engine_source_pool() {
                for _ in 0..3 {
                    let _s = OracleEngineSource::connect_with_pool(cfg, secrets, 4);
                }
            }
            fn poll_connector_new() {
                for _ in 0..3 {
                    let _c = OracleConnector::new(cfg, secrets);
                }
            }
            fn clean_before_loop() {
                let _s = OracleEngineSource::connect_with_pool(cfg, secrets, 4);
                let _c = OracleConnector::new(cfg, secrets);
                Fx::open_owner();
                loop {
                    work();
                }
            }
        "#;
        let sf = parse_source("crates/dse-fixture/tests/m1.rs", "dse-fixture", src).unwrap();
        let findings = lint_file(&sf);
        for expected in [
            "poll_assoc",
            "poll_method_connect",
            "poll_engine_source",
            "poll_engine_source_pool",
            "poll_connector_new",
        ] {
            assert!(
                findings.iter().any(|f| f.function == expected),
                "expected `{expected}` to be flagged, got: {findings:#?}"
            );
        }
        assert!(
            !findings.iter().any(|f| f.function == "clean_before_loop"),
            "clean_before_loop should not be flagged, got: {findings:#?}"
        );
    }
}
