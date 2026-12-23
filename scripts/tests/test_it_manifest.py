"""Tier 0: the host manifest that dev/it/in-workspace.sh mirrors the worktree from."""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "dev" / "it" / "manifest.py"


class ManifestTest(unittest.TestCase):
    def test_hashes_files_records_links_and_skips_build_state(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d) / "wt"
            (root / "crates" / "a" / "src").mkdir(parents=True)
            (root / "crates" / "a" / "src" / "lib.rs").write_text("pub fn a() {}\n")
            (root / "Cargo.toml").write_text("[workspace]\n")
            (root / ".git").write_text("gitdir: elsewhere\n")  # linked worktree
            for skipped in ["target/debug", ".cargo-home/registry", ".scale-tmp-1", ".tc-soak-chaos-2"]:
                (root / skipped).mkdir(parents=True)
                (root / skipped / "x").write_text("x")
            (root / "dev").mkdir()
            os.symlink("/nowhere/.env", root / "dev" / ".env")
            out = Path(d) / "m"
            subprocess.run([sys.executable, str(SCRIPT), str(root), str(out)], check=True)
            sums = Path(str(out) + ".sum").read_text().splitlines()
            links = Path(str(out) + ".lnk").read_text().splitlines()
        paths = [line[66:] for line in sums]
        self.assertEqual(paths, sorted(paths, key=str.encode))
        self.assertEqual(set(paths), {"./Cargo.toml", "./crates/a/src/lib.rs"})
        self.assertTrue(all(len(line.split("  ")[0]) == 64 for line in sums))
        self.assertEqual(links, ["./dev/.env\t/nowhere/.env"])


if __name__ == "__main__":
    unittest.main()
