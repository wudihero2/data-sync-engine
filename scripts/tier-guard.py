#!/usr/bin/env python3
"""Verify that every integration test target and live-gated test belongs to a tier.

Enumerates every Cargo integration test target (crates/*/tests/*.rs and [[test]]
entries in crates/*/Cargo.toml) plus every live-gated or #[ignore] test function,
and verifies against scripts/check.sh (Tier 0), scripts/it.sh + scripts/matrix.sh +
scripts/it-artifacts.py (Tier 1), and Tier 2 entry points (scripts/systest.sh,
scripts/k8s-matrix-build.sh, scripts/coordination-sim.sh, docs/quickstart.md).

Fails with file path and test name if:
  - a live test target is not mapped to any Tier 1 or Tier 2 chunk;
  - a #[ignore] test is not explicitly run by a Tier 1/2 runner or listed in EXCEPTIONS;
  - an offline test target is excluded from Tier 0 (scripts/check.sh);
  - scripts/it.sh and scripts/it-artifacts.py disagree on Tier 1 targets;
  - an entry in EXCEPTIONS is stale (no longer matches any test).
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parent.parent

# Explicit documented exceptions: (package, target, test_name_or_None) -> reason.
# Stale entries fail the check.
EXCEPTIONS: dict[tuple[str, str, str | None], str] = {}

# Env vars that gate live backend execution when read at runtime.
LIVE_ENV_VARS = frozenset({
    "DSE_IT_REQUIRED",
    "DSE_IT_MATRIX",
    "DSE_IT_CHAOS",
    "DSE_IT_SCALE_OUT",
    "DSE_IT_QUICKSTART",
    "DSE_IT_SCALE_RUN",
    "DSE_IT_DATAINIT_RUN",
    "DSE_IT_TC_SOAK",
    "DSE_K8S_E2E_STEP",
    "DSE_PG_URL",
    "DSE_S3_ENDPOINT",
    "DSE_DORIS_MYSQL_HOST",
    "DSE_ORACLE_DSN",
})

# Patterns that read a live env var as a runtime gate.
ENV_READ_RE = re.compile(
    r"""(?:env::var|var_os|get_req|get|env)\s*\(\s*"(DSE_[A-Z0-9_]+)"\s*\)"""
)
TEST_ATTR_RE = re.compile(
    r"#\[(?:[a-zA-Z0-9_]+::)*test(?:\s*\([^)]*\))?\]"
)
IGNORE_ATTR_RE = re.compile(r"#\[ignore(?:\s*=\s*\"([^\"]*)\")?\]")
CFG_IT_ATTR_RE = re.compile(r'#\[cfg\([^)]*feature\s*=\s*"it"[^)]*\)\]')
FN_DECL_RE = re.compile(r"(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(")


@dataclass
class TestFnInfo:
    name: str
    line: int
    ignored: bool
    ignore_reason: str | None = None
    cfg_it: bool = False


@dataclass
class TestTarget:
    package: str
    target: str
    path: Path
    has_cfg_it: bool = False
    live_env_reads: list[str] = field(default_factory=list)
    test_fns: list[TestFnInfo] = field(default_factory=list)

    @property
    def is_live(self) -> bool:
        return self.has_cfg_it or bool(self.live_env_reads)

    @property
    def rel_path(self) -> str:
        return str(self.path)


def parse_test_functions(text: str) -> list[TestFnInfo]:
    """Extract #[test] / #[tokio::test] functions with their #[ignore] and #[cfg(feature = \"it\")] attrs."""
    lines = text.splitlines()
    out: list[TestFnInfo] = []
    pending_attrs: list[str] = []
    in_attr = False

    for idx, raw in enumerate(lines, start=1):
        stripped = raw.strip()
        if not stripped or stripped.startswith("//"):
            continue
        if stripped.startswith("#["):
            pending_attrs.append(stripped)
            in_attr = stripped.count("[") > stripped.count("]")
            continue
        if in_attr:
            pending_attrs[-1] += " " + stripped
            if pending_attrs[-1].count("[") <= pending_attrs[-1].count("]"):
                in_attr = False
            continue
        m = FN_DECL_RE.match(stripped)
        if m and pending_attrs:
            attr_blob = " ".join(pending_attrs)
            if TEST_ATTR_RE.search(attr_blob):
                ign = IGNORE_ATTR_RE.search(attr_blob)
                out.append(
                    TestFnInfo(
                        name=m.group(1),
                        line=idx,
                        ignored=ign is not None,
                        ignore_reason=ign.group(1) if ign else None,
                        cfg_it=CFG_IT_ATTR_RE.search(attr_blob) is not None,
                    )
                )
            pending_attrs.clear()
        else:
            pending_attrs.clear()
    return out


def discover_targets(root: Path) -> list[TestTarget]:
    """Enumerate all Cargo integration test targets under crates/*/tests/*.rs and [[test]] entries."""
    targets: dict[tuple[str, str], TestTarget] = {}
    crates_dir = root / "crates"
    if not crates_dir.is_dir():
        return []

    for crate_dir in sorted(p for p in crates_dir.iterdir() if p.is_dir()):
        cargo_toml = crate_dir / "Cargo.toml"
        if not cargo_toml.is_file():
            continue
        pkg = crate_dir.name
        toml_text = cargo_toml.read_text(encoding="utf-8")

        # 1. Auto-discovered crates/<pkg>/tests/*.rs
        tests_dir = crate_dir / "tests"
        if tests_dir.is_dir():
            for rs in sorted(tests_dir.glob("*.rs")):
                targets[(pkg, rs.stem)] = _inspect_target(root, pkg, rs.stem, rs)

        # 2. Explicit [[test]] entries in Cargo.toml
        for block in re.split(r"(?m)^\s*\[\[test\]\]\s*$", toml_text)[1:]:
            # Stop at next TOML table header
            block = re.split(r"(?m)^\s*\[", block, maxsplit=1)[0]
            name_m = re.search(r'(?m)^\s*name\s*=\s*"([^"]+)"', block)
            if not name_m:
                continue
            name = name_m.group(1)
            path_m = re.search(r'(?m)^\s*path\s*=\s*"([^"]+)"', block)
            rs_path = crate_dir / (path_m.group(1) if path_m else f"tests/{name}.rs")
            if rs_path.is_file():
                targets[(pkg, name)] = _inspect_target(root, pkg, name, rs_path)

    return [targets[k] for k in sorted(targets)]


def _inspect_target(root: Path, pkg: str, target: str, path: Path) -> TestTarget:
    txt = path.read_text(encoding="utf-8")
    # Strip // comments before scanning for #[cfg(feature = "it")] and env reads.
    code_only = "\n".join(line.split("//", 1)[0] for line in txt.splitlines())
    has_cfg_it = bool(re.search(r'#\s*!?\s*\[cfg\([^)]*feature\s*=\s*"it"[^)]*\)\]', code_only))
    live_envs = sorted(
        {m.group(1) for m in ENV_READ_RE.finditer(code_only) if m.group(1) in LIVE_ENV_VARS}
    )
    rel = path.relative_to(root)
    return TestTarget(
        package=pkg,
        target=target,
        path=rel,
        has_cfg_it=has_cfg_it,
        live_env_reads=live_envs,
        test_fns=parse_test_functions(txt),
    )


def discover_tier1_from_scripts(root: Path, all_targets: list[TestTarget]) -> dict[tuple[str, str], str]:
    """Parse scripts/it.sh and scripts/matrix.sh to map (package, target) -> Tier 1 chunk."""
    mapped: dict[tuple[str, str], str] = {}
    by_pkg: dict[str, list[TestTarget]] = {}
    for t in all_targets:
        by_pkg.setdefault(t.package, []).append(t)

    it_sh = (root / "scripts" / "it.sh").read_text(encoding="utf-8")

    # Host packages loop: `for package in coord-pg state-pg ...; do`
    m_host = re.search(r"for\s+package\s+in\s+([^;]+);\s*do\s*\n\s*targets=\(\)", it_sh)
    if m_host:
        for short in m_host.group(1).split():
            pkg = f"dse-{short}"
            for t in by_pkg.get(pkg, []):
                if t.has_cfg_it:
                    mapped[(pkg, t.target)] = f"tier1:{short}"

    # Oracle packages loop: `for package in source-oracle dq reconcile bench; do`
    # The whole loop body up to its `done` must contain the run_step that runs every target
    # (`--test '*'`) of "dse-$package", however many setup lines precede it.
    m_ora = None
    for m_loop in re.finditer(r"(?m)^(\s*)for\s+package\s+in\s+([^;\n]+);\s*do\b(.*?)^\1done\b", it_sh, re.S):
        body = m_loop.group(3)
        if re.search(r"run_step\s+\"oracle-[^\n]*\"dse-\$package\"[^\n]*--test\s+'\*'", body):
            m_ora = m_loop
            break
    if m_ora:
        for short in m_ora.group(2).split():
            pkg = f"dse-{short}"
            chunk = f"oracle-{short.removesuffix('-oracle')}"
            for t in by_pkg.get(pkg, []):
                mapped[(pkg, t.target)] = f"tier1:{chunk}"

    # Explicit run_step lines with `--test <name>`
    # Join backslash-continued lines first.
    joined_it = re.sub(r"\\\n\s*", " ", it_sh)
    for line in joined_it.splitlines():
        m_step = re.search(r"\brun_step\s+([a-zA-Z0-9_-]+)\s+(.+)$", line)
        if not m_step:
            continue
        chunk_name, rest = m_step.group(1), m_step.group(2)
        m_pkg = re.search(r"\b(dse-[a-z0-9-]+)\b", rest)
        if not m_pkg:
            continue
        pkg = m_pkg.group(1)
        for tname in re.findall(r"--test\s+([A-Za-z0-9_]+)", rest):
            mapped[(pkg, tname)] = f"tier1:{chunk_name}"

    # Matrix script: storage_matrix (worker) and store_select_it (server)
    matrix_sh = (root / "scripts" / "matrix.sh").read_text(encoding="utf-8")
    if "storage_matrix" in matrix_sh and "scripts/matrix.sh" in it_sh:
        mapped[("dse-worker", "storage_matrix")] = "tier1:storage-matrix"
    if "store_select_it" in matrix_sh:
        mapped.setdefault(("dse-server", "store_select_it"), "tier1:server")

    return mapped


def discover_tier1_artifacts(root: Path, all_targets: list[TestTarget]) -> set[tuple[str, str]]:
    """Parse scripts/it-artifacts.py HOST and LINUX maps."""
    path = root / "scripts" / "it-artifacts.py"
    if not path.is_file():
        return set()
    txt = path.read_text(encoding="utf-8")
    by_pkg: dict[str, list[TestTarget]] = {}
    for t in all_targets:
        by_pkg.setdefault(t.package, []).append(t)

    art: set[tuple[str, str]] = set()
    m_host = re.search(r"for\s+package\s+in\s+\[([^\]]+)\]:", txt)
    if m_host:
        for short in re.findall(r'"([^"]+)"', m_host.group(1)):
            pkg = f"dse-{short}"
            for t in by_pkg.get(pkg, []):
                if t.has_cfg_it:
                    art.add((pkg, t.target))

    for pkg, tlist in re.findall(r'HOST\["([^"]+)"\]\s*=\s*\[([^\]]+)\]', txt):
        for tname in re.findall(r'"([^"]+)"', tlist):
            art.add((pkg, tname))

    m_lin = re.search(r"for\s+p\s+in\s+\[([^\]]+)\]", txt)
    if m_lin:
        for short in re.findall(r'"([^"]+)"', m_lin.group(1)):
            pkg = f"dse-{short}"
            for t in by_pkg.get(pkg, []):
                art.add((pkg, t.target))

    m_upd = re.search(r"LINUX\.update\(\{([^}]+)\}\)", txt, re.S)
    if m_upd:
        for pkg, tlist in re.findall(r'"([^"]+)"\s*:\s*\[([^\]]+)\]', m_upd.group(1)):
            for tname in re.findall(r'"([^"]+)"', tlist):
                art.add((pkg, tname))

    return art


def discover_tier2(root: Path) -> tuple[dict[tuple[str, str], str], set[tuple[str, str, str]]]:
    """Discover Tier 2 targets and explicitly invoked #[ignore] test functions."""
    targets: dict[tuple[str, str], str] = {}
    ignored_invoked: set[tuple[str, str, str]] = set()

    # scripts/systest.sh
    systest = root / "scripts" / "systest.sh"
    if systest.is_file():
        txt = systest.read_text(encoding="utf-8")
        for m in re.finditer(r"run-oracle-it\.sh\s+(dse-[a-z0-9-]+)\s+--[^\n]*--test\s+([A-Za-z0-9_]+)", txt):
            targets[(m.group(1), m.group(2))] = "tier2:scripts/systest.sh"

    # scripts/k8s-matrix-build.sh
    k8s_build = root / "scripts" / "k8s-matrix-build.sh"
    if k8s_build.is_file():
        txt = k8s_build.read_text(encoding="utf-8")
        for m in re.finditer(r"-p\s+(dse-[a-z0-9-]+)\s+--test\s+([A-Za-z0-9_]+)", txt):
            targets[(m.group(1), m.group(2))] = "tier2:scripts/matrix.sh --k8s"

    # scripts/coordination-sim.sh (runs #[ignore] test with --ignored)
    coord_sim = root / "scripts" / "coordination-sim.sh"
    if coord_sim.is_file():
        txt = coord_sim.read_text(encoding="utf-8")
        for m in re.finditer(
            r"-p\s+(dse-[a-z0-9-]+)\s+--test\s+([A-Za-z0-9_]+)[^\n]*--ignored(?:\s+--exact\s+([A-Za-z0-9_]+))?",
            txt,
        ):
            targets[(m.group(1), m.group(2))] = "tier2:scripts/coordination-sim.sh"
            if m.group(3):
                ignored_invoked.add((m.group(1), m.group(2), m.group(3)))

    # docs/quickstart.md (Tier 2 quickstart command)
    quickstart = root / "docs" / "quickstart.md"
    if quickstart.is_file():
        txt = quickstart.read_text(encoding="utf-8")
        if "DSE_IT_QUICKSTART=1" in txt and "--test quickstart_it" in txt:
            targets[("dse-systest", "quickstart_it")] = "tier2:docs/quickstart.md (DSE_IT_QUICKSTART=1)"

    return targets, ignored_invoked


def check_tier0_exclusions(root: Path) -> list[str]:
    """Verify scripts/check.sh runs workspace tests with all features and no exclusions."""
    check_sh = root / "scripts" / "check.sh"
    if not check_sh.is_file():
        return ["scripts/check.sh is missing"]
    txt = check_sh.read_text(encoding="utf-8")
    errors: list[str] = []
    m = re.search(r"(?m)^cargo\s+test\s+(.+)$", txt)
    if not m:
        return ["scripts/check.sh does not run `cargo test`"]
    args = m.group(1)
    if "--workspace" not in args:
        errors.append("scripts/check.sh `cargo test` must include --workspace so no offline crate is skipped")
    if "--all-features" not in args:
        errors.append("scripts/check.sh `cargo test` must include --all-features so gated targets compile in Tier 0")
    for bad_flag in ("--exclude", "--skip"):
        if bad_flag in args:
            errors.append(f"scripts/check.sh `cargo test` must not exclude offline tests ({bad_flag})")
    return errors


def check_repo(
    root: Path = ROOT,
    exceptions: dict[tuple[str, str, str | None], str] | None = None,
) -> tuple[list[str], dict[str, list[tuple[str, str, str]]]]:
    """Run all tier-guard checks. Returns (errors, tier_map)."""
    exc = EXCEPTIONS if exceptions is None else exceptions
    used_exceptions: set[tuple[str, str, str | None]] = set()
    errors: list[str] = []

    errors.extend(check_tier0_exclusions(root))

    all_targets = discover_targets(root)
    tier1 = discover_tier1_from_scripts(root, all_targets)
    tier1_art = discover_tier1_artifacts(root, all_targets)
    tier2, tier2_ignored = discover_tier2(root)

    tier_map: dict[str, list[tuple[str, str, str]]] = {
        "tier0": [],
        "tier1": [],
        "tier2": [],
    }

    for t in all_targets:
        key = (t.package, t.target)
        # Check #[ignore] functions in every target (both offline and live)
        for fn in t.test_fns:
            if not fn.ignored:
                continue
            ign_key = (t.package, t.target, fn.name)
            if ign_key in exc:
                used_exceptions.add(ign_key)
                continue
            if ign_key not in tier2_ignored:
                errors.append(
                    f"UNMAPPED #[ignore] test: {t.rel_path}:{fn.line} :: {fn.name} "
                    f"(not invoked with --ignored by any Tier 1/2 runner and not in EXCEPTIONS)"
                )

        if t.is_live:
            in_t1 = key in tier1
            in_t2 = key in tier2
            if in_t1:
                tier_map["tier1"].append((t.package, t.target, tier1[key]))
            elif in_t2:
                tier_map["tier2"].append((t.package, t.target, tier2[key]))
            elif (t.package, t.target, None) in exc:
                used_exceptions.add((t.package, t.target, None))
                tier_map["tier2"].append((t.package, t.target, f"exception:{exc[(t.package, t.target, None)]}"))
            else:
                fn_names = ", ".join(fn.name for fn in t.test_fns) or "<no test fns>"
                errors.append(
                    f"UNMAPPED live target: {t.rel_path} ({t.package}/{t.target}) "
                    f"[tests: {fn_names}] is not mapped to any Tier 1 or Tier 2 chunk"
                )
        else:
            tier_map["tier0"].append((t.package, t.target, "tier0:scripts/check.sh"))

    # Also check #[ignore] in unit tests (crates/*/src/**/*.rs)
    crates_dir = root / "crates"
    if crates_dir.is_dir():
        for rs in sorted(crates_dir.glob("*/src/**/*.rs")):
            pkg = rs.relative_to(crates_dir).parts[0]
            for fn in parse_test_functions(rs.read_text(encoding="utf-8")):
                if not fn.ignored:
                    continue
                ign_key = (pkg, "lib", fn.name)
                if ign_key in exc:
                    used_exceptions.add(ign_key)
                    continue
                errors.append(
                    f"UNMAPPED #[ignore] unit test: {rs.relative_to(root)}:{fn.line} :: {fn.name} "
                    f"(excluded from Tier 0 and not in EXCEPTIONS)"
                )

    # Cross-check scripts/it.sh Tier 1 targets against scripts/it-artifacts.py
    if (root / "scripts" / "it-artifacts.py").is_file():
        # Note: store_select_it is in HOST['dse-server'] via feature = "it"
        it_sh_keys = set(tier1.keys())
        missing_in_art = sorted(it_sh_keys - tier1_art)
        extra_in_art = sorted(tier1_art - it_sh_keys)
        for pkg, target in missing_in_art:
            errors.append(
                f"TIER 1 DRIFT: {pkg}/{target} is run by scripts/it.sh ({tier1[(pkg, target)]}) "
                f"but missing from scripts/it-artifacts.py"
            )
        for pkg, target in extra_in_art:
            errors.append(
                f"TIER 1 DRIFT: {pkg}/{target} is built by scripts/it-artifacts.py "
                f"but not invoked by scripts/it.sh"
            )

    # Reject stale exceptions
    for k in sorted(exc.keys()):
        if k not in used_exceptions:
            errors.append(f"STALE EXCEPTION: {k} no longer matches any test")

    return errors, tier_map


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="Print the full tier map")
    args = parser.parse_args(argv)

    errors, tier_map = check_repo(ROOT)
    if args.list:
        for tier in ("tier0", "tier1", "tier2"):
            items = tier_map[tier]
            print(f"=== {tier.upper()} ({len(items)} integration targets) ===")
            for pkg, target, where in items:
                print(f"  {pkg}/{target:<32s} -> {where}")

    if errors:
        print(f"tier-guard FAILED ({len(errors)} issue(s)):", file=sys.stderr)
        for e in errors:
            print(f"  - {e}", file=sys.stderr)
        return 1

    total = sum(len(v) for v in tier_map.values())
    print(
        f"tier-guard OK: {total} integration targets verified "
        f"(tier0={len(tier_map['tier0'])}, tier1={len(tier_map['tier1'])}, tier2={len(tier_map['tier2'])})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
