import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

spec = importlib.util.spec_from_file_location(
    "tier_guard", Path(__file__).parents[1] / "tier-guard.py"
)
tg = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = tg
spec.loader.exec_module(tg)


def _write(root: Path, rel: str, content: str) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")


def _minimal_repo(root: Path) -> None:
    _write(
        root,
        "scripts/check.sh",
        "#!/bin/sh\ncargo test --workspace --all-features --no-fail-fast\n",
    )
    _write(
        root,
        "scripts/it.sh",
        """#!/usr/bin/env bash
for package in alpha; do
    targets=()
    for file in crates/dse-"$package"/tests/*.rs; do
        if grep -q 'feature = "it"' "$file"; then
            targets+=(--test "$(basename "$file" .rs)")
        fi
    done
    run_step "$package" it_cargo -p "dse-$package" --features it "${targets[@]}"
done
run_step worker-all dev/it/run-oracle-it.sh dse-worker -- --test live_w
""",
    )
    _write(root, "scripts/matrix.sh", "#!/usr/bin/env bash\n")
    _write(
        root,
        "scripts/it-artifacts.py",
        """HOST = {}
for package in ["alpha"]:
    HOST["dse-" + package] = []
LINUX = {}
LINUX.update({"dse-worker": ["live_w"]})
""",
    )
    _write(root, "crates/dse-alpha/Cargo.toml", '[package]\nname = "dse-alpha"\n')
    _write(
        root,
        "crates/dse-alpha/tests/offline_a.rs",
        "#[test]\nfn fast_unit() {}\n",
    )
    _write(
        root,
        "crates/dse-alpha/tests/live_a.rs",
        '#! [cfg(feature = "it")]\n#[tokio::test]\nasync fn runs_live() {}\n',
    )
    _write(root, "crates/dse-worker/Cargo.toml", '[package]\nname = "dse-worker"\n')
    _write(
        root,
        "crates/dse-worker/tests/live_w.rs",
        '#[cfg(feature = "it")]\nmod live { #[tokio::test]\nasync fn w_live() {} }\n',
    )


class TierGuardTests(unittest.TestCase):
    def test_real_repository_passes(self):
        errors, tier_map = tg.check_repo(tg.ROOT)
        self.assertEqual(errors, [], f"unexpected tier-guard errors: {errors}")
        self.assertGreaterEqual(len(tier_map["tier0"]), 30)
        self.assertGreaterEqual(len(tier_map["tier1"]), 40)
        self.assertGreaterEqual(len(tier_map["tier2"]), 3)

    def test_unmapped_live_target_fails_with_file_and_test_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _minimal_repo(root)
            _write(
                root,
                "crates/dse-worker/tests/orphan_it.rs",
                '#![cfg(feature = "it")]\n#[tokio::test]\nasync fn forgotten_live_case() {}\n',
            )
            errors, _ = tg.check_repo(root, exceptions={})
            self.assertTrue(
                any(
                    "orphan_it.rs" in e and "forgotten_live_case" in e
                    for e in errors
                ),
                f"expected file & test name in error, got: {errors}",
            )

    def test_unmapped_ignore_test_fails_unless_excepted_and_stale_exception_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _minimal_repo(root)
            _write(
                root,
                "crates/dse-alpha/tests/offline_a.rs",
                '#[test]\n#[ignore = "slow"]\nfn skipped_case() {}\n',
            )
            errors, _ = tg.check_repo(root, exceptions={})
            self.assertTrue(
                any("offline_a.rs" in e and "skipped_case" in e for e in errors),
                f"expected unmapped #[ignore] error, got: {errors}",
            )

            # Documenting an explicit exception clears the error.
            errors_ok, _ = tg.check_repo(
                root,
                exceptions={("dse-alpha", "offline_a", "skipped_case"): "tracked"},
            )
            self.assertEqual(errors_ok, [])

            # A stale exception must fail.
            errors_stale, _ = tg.check_repo(
                root,
                exceptions={
                    ("dse-alpha", "offline_a", "skipped_case"): "tracked",
                    ("dse-alpha", "offline_a", "nonexistent"): "stale",
                },
            )
            self.assertTrue(any("STALE EXCEPTION" in e for e in errors_stale))

    def test_tier0_exclusion_in_check_sh_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _minimal_repo(root)
            _write(
                root,
                "scripts/check.sh",
                "#!/bin/sh\ncargo test --workspace --all-features --exclude dse-alpha\n",
            )
            errors, _ = tg.check_repo(root, exceptions={})
            self.assertTrue(any("--exclude" in e for e in errors))

    def test_it_sh_and_it_artifacts_drift_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _minimal_repo(root)
            _write(
                root,
                "scripts/it-artifacts.py",
                """HOST = {}
for package in ["alpha"]:
    HOST["dse-" + package] = []
LINUX = {}
LINUX.update({"dse-worker": []})
""",
            )
            errors, _ = tg.check_repo(root, exceptions={})
            self.assertTrue(
                any("TIER 1 DRIFT" in e and "dse-worker/live_w" in e for e in errors),
                f"expected drift error, got: {errors}",
            )

    def test_oracle_loop_maps_every_target_however_long_its_body(self):
        oracle_loop = """
        for package in beta; do
""" + "".join(f"            # setup line {i}\n" for i in range(20)) + """            run_step "oracle-${package%-oracle}" "$oracle_users" dev/it/run-oracle-it.sh "dse-$package" -- --test '*' --no-fail-fast
        done
"""
        for body, expect_ok in ((oracle_loop, True), (oracle_loop.replace("--test '*'", "--test one"), False)):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                _minimal_repo(root)
                it_sh = (root / "scripts/it.sh").read_text() + body
                _write(root, "scripts/it.sh", it_sh)
                _write(root, "crates/dse-beta/Cargo.toml", '[package]\nname = "dse-beta"\n')
                _write(
                    root,
                    "crates/dse-beta/tests/beta_it.rs",
                    '#![cfg(feature = "it")]\n#[tokio::test]\nasync fn beta_live() {}\n',
                )
                _write(
                    root,
                    "scripts/it-artifacts.py",
                    """HOST = {}
for package in ["alpha"]:
    HOST["dse-" + package] = []
LINUX = {
    "dse-" + p: []
    for p in ["beta"]
}
LINUX.update({"dse-worker": ["live_w"]})
""",
                )
                errors, tier_map = tg.check_repo(root, exceptions={})
                unmapped = [e for e in errors if "beta_it" in e]
                if expect_ok:
                    self.assertEqual(unmapped, [], errors)
                else:
                    self.assertTrue(unmapped, f"expected beta_it unmapped, got: {errors}")


if __name__ == "__main__":
    unittest.main()
