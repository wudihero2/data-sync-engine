//! Tier 0: every SQL text the workspace hands to the `oracle` crate uses binds
//! and comes from a bounded set (see docs/oracle-sql-audit.md, "Enforcement").

mod engine;

use engine::registry::REGISTRY;
use engine::{Finding, Globals, SourceFile, Stats};
use std::path::{Path, PathBuf};
use std::time::Instant;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .unwrap()
        .to_path_buf()
}

fn load_workspace() -> Vec<SourceFile> {
    let root = root();
    let mut out = vec![];
    for (name, dir) in engine::oracle_crates(&root) {
        let mut files = vec![];
        for sub in ["src", "tests", "benches", "examples"] {
            engine::rust_files(&dir.join(sub), &mut files);
        }
        for f in files {
            let rel = f
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let src = std::fs::read_to_string(&f).unwrap();
            out.push(engine::parse_source(&rel, &name, &src).unwrap_or_else(|e| panic!("{e}")));
        }
    }
    out
}

fn lint_all(files: &[SourceFile], globals: &Globals, stats: &mut Stats) -> Vec<Finding> {
    let mut out = vec![];
    for f in files {
        stats.files += 1;
        out.extend(engine::lint_file(f, &REGISTRY, globals, stats));
    }
    out
}

#[test]
fn workspace_oracle_sql_uses_binds() {
    let started = Instant::now();
    let files = load_workspace();
    let crates: std::collections::BTreeSet<_> =
        files.iter().map(|f| f.crate_name.clone()).collect();
    for expected in [
        "dse-source-oracle",
        "dse-dq",
        "dse-reconcile",
        "dse-worker",
        "dse-bench",
        "dse-systest",
        "dse-pipeline",
    ] {
        assert!(
            crates.contains(expected),
            "crate {expected} no longer depends on oracle? update this test"
        );
    }
    let globals = engine::collect_globals(&files);

    // Every registered function must still exist where the registry says.
    for f in REGISTRY.builders.iter().chain(REGISTRY.sinks) {
        let params = globals
            .params_of(f)
            .unwrap_or_else(|| panic!("registry entry {}::{} not found", f.file, f.name));
        for p in f.sql_params {
            assert!(
                params.iter().any(|x| x == p),
                "{}::{} has no parameter `{p}`",
                f.file,
                f.name
            );
        }
    }

    let mut stats = Stats::default();
    let findings = lint_all(&files, &globals, &mut stats);

    let allow_text =
        std::fs::read_to_string(root().join("crates/dse-sqllint/allowlist.toml")).unwrap();
    let allow = engine::parse_allowlist(&allow_text).unwrap();
    let mut used = vec![false; allow.len()];
    let mut remaining = vec![];
    for f in findings {
        match allow.iter().position(|a| a.matches(&f)) {
            Some(i) => used[i] = true,
            None => remaining.push(f),
        }
    }
    let elapsed = started.elapsed();
    eprintln!(
        "sqllint: {} files, {} Oracle SQL call sites ({} with a verified Oracle receiver), {} async same-name calls skipped, {} sink calls, {} builders checked, {:?}",
        stats.files,
        stats.call_sites,
        stats.verified_receivers,
        stats.skipped_async,
        stats.sink_calls,
        stats.builders_checked,
        elapsed
    );
    eprintln!("sqllint: call sites per crate {:?}", stats.per_crate);
    let stale: Vec<_> = allow
        .iter()
        .zip(&used)
        .filter(|(_, u)| !**u)
        .map(|(a, _)| a)
        .collect();
    let mut msg = String::new();
    for f in &remaining {
        msg.push_str(&format!("{f}\n"));
    }
    for a in &stale {
        msg.push_str(&format!(
            "unused allowlist entry {}::{} — remove it\n",
            a.file, a.function
        ));
    }
    assert!(
        msg.is_empty(),
        "{} Oracle SQL bind violation(s):\n{msg}\nHint: bind values (:n) with fixed shapes (sql::placeholders, padded_batches), \
         quote identifiers with quote_ident, and register new builders in crates/dse-sqllint/tests/engine/registry.rs.",
        remaining.len()
    );
    assert!(
        stats.call_sites > 200,
        "suspiciously few call sites: {}",
        stats.call_sites
    );
    assert!(elapsed.as_secs() < 5, "lint took {elapsed:?}");
}

fn lint_fixture(name: &str, crate_name: &str) -> Vec<Finding> {
    let path = root().join("crates/dse-sqllint/tests/fixtures").join(name);
    let src = std::fs::read_to_string(&path).unwrap();
    // Fixtures pose as product code of a crate so all rules apply.
    let rel = format!("crates/{crate_name}/src/{name}");
    let file = engine::parse_source(&rel, crate_name, &src).unwrap();
    let globals = engine::collect_globals(std::slice::from_ref(&file));
    let mut stats = Stats::default();
    engine::lint_file(&file, &REGISTRY, &globals, &mut stats)
}

fn assert_flags(name: &str, needles: &[&str]) {
    let f = lint_fixture(name, "dse-fixture");
    for n in needles {
        assert!(
            f.iter()
                .any(|x| x.message.contains(n) || x.function.contains(n)),
            "{name}: expected a finding containing {n:?}, got:\n{}",
            f.iter().map(|x| format!("  {x}\n")).collect::<String>()
        );
    }
}

#[test]
fn negative_fixture_format_with_value() {
    assert_flags(
        "bad_format_value.rs",
        &["runtime value `id: i64`", "interpolates `min_qty`"],
    );
}

#[test]
fn negative_fixture_in_list_of_literals() {
    assert_flags(
        "bad_in_list.rs",
        &[
            "interpolates `in_list`: value `s` formatted inside a quoted SQL literal",
            "interpolates `list`: runtime value `ids: &[i64]`",
        ],
    );
}

#[test]
fn negative_fixture_string_literal() {
    assert_flags(
        "bad_string_literal.rs",
        &[
            "string literal 'ABC'",
            "value `code` formatted inside a quoted SQL literal",
        ],
    );
}

#[test]
fn negative_fixture_numeric_literal() {
    assert_flags(
        "bad_numeric_literal.rs",
        &[
            "number literal 42",
            "SQL constant contains number literal 7",
        ],
    );
}

#[test]
fn negative_fixture_untraceable() {
    assert_flags(
        "bad_untraceable.rs",
        &[
            "not an approved SQL builder",
            "self.sql",
            "bypasses the runtime literal guard",
        ],
    );
}

#[test]
fn negative_fixture_raw_oracle_types() {
    let f = lint_fixture("bad_raw_oracle.rs", "dse-fixture");
    let raw: Vec<_> = f
        .iter()
        .filter(|x| x.message.starts_with(engine::raw::TAG))
        .collect();
    let dump = || raw.iter().map(|x| format!("  {x}\n")).collect::<String>();
    for needle in [
        "`use` renames `oracle::Connection` to `Db`",
        "`use` names `oracle::pool`",
        "`use oracle::*`",
        "names `oracle::Connection`",
        "names `ora::Statement`",
        "names `ora_crate::Connector::new`",
        "names `oracle::Connection::query`",
        "explicit deref before `.query(..)`",
        "explicit deref before `.execute(..)`",
    ] {
        assert!(
            raw.iter().any(|x| x.message.contains(needle)),
            "expected a [raw-oracle] finding containing {needle:?}, got:\n{}",
            dump()
        );
    }
    // The Arc field and the type alias are flagged where they are declared.
    let lines: std::collections::BTreeSet<_> = raw.iter().map(|x| x.line).collect();
    for l in [13, 16] {
        assert!(lines.contains(&l), "line {l} not flagged:\n{}", dump());
    }
    // `sql_type` stays usable for bind parameters.
    assert!(
        !raw.iter().any(|x| x.message.contains("sql_type")),
        "{}",
        dump()
    );
}

#[test]
fn positive_fixture_is_clean() {
    let f = lint_fixture("good.rs", "dse-fixture");
    assert!(
        f.is_empty(),
        "good.rs should be clean:\n{}",
        f.iter().map(|x| format!("  {x}\n")).collect::<String>()
    );
}

#[test]
fn fixture_mode_accepts_fixed_text_but_not_values() {
    let path = root().join("crates/dse-sqllint/tests/fixtures/fixture_mode.rs");
    let src = std::fs::read_to_string(&path).unwrap();
    let file = engine::parse_source(
        "crates/dse-fixture/tests/fixture_mode.rs",
        "dse-fixture",
        &src,
    )
    .unwrap();
    let globals = engine::collect_globals(std::slice::from_ref(&file));
    let f: Vec<_> = engine::lint_file(&file, &REGISTRY, &globals, &mut Stats::default())
        .into_iter()
        .filter(|x| !x.message.starts_with(engine::raw::TAG))
        .collect();
    let funcs: std::collections::BTreeSet<_> = f.iter().map(|x| x.function.as_str()).collect();
    assert_eq!(
        funcs.into_iter().collect::<Vec<_>>(),
        ["value_in_loop", "value_in_quotes"],
        "{}",
        f.iter().map(|x| format!("  {x}\n")).collect::<String>()
    );
}

#[test]
fn allowlist_parser() {
    let a = engine::parse_allowlist(
        "# c\n[[allow]]\nfile = \"a.rs\"\nfunction = \"f\"\nreason = \"fixed per configured table\"\ncontains = \"x\"\n",
    )
    .unwrap();
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].contains.as_deref(), Some("x"));
    assert!(
        engine::parse_allowlist("[[allow]]\nfile = \"a.rs\"\nfunction = \"f\"\nreason = \"x\"\n")
            .is_err()
    );
    // Whole-file entries must be narrowed by `contains`.
    assert!(
        engine::parse_allowlist(
            "[[allow]]\nfile = \"a.rs\"\nfunction = \"*\"\nreason = \"fixture owner connection\"\n"
        )
        .is_err()
    );
    let w = engine::parse_allowlist(
        "[[allow]]\nfile = \"a.rs\"\nfunction = \"*\"\ncontains = \"[raw-oracle]\"\nreason = \"fixture owner connection\"\n",
    )
    .unwrap();
    let hit = Finding {
        file: "a.rs".into(),
        line: 1,
        function: "any_fn".into(),
        message: "[raw-oracle] names `oracle::Connection`".into(),
    };
    let other = Finding {
        message: "string literal 'ABC'".into(),
        ..hit.clone()
    };
    assert!(w[0].matches(&hit));
    assert!(!w[0].matches(&other));
}
