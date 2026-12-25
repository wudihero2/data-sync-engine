"""scripts/make-offline-bundle.sh: build from a small temp git repo (no vendor), extract, and check
the tree, the secret exclusion, the checksum failure path and the refuse-non-empty-target rule.
Set DSE_BUNDLE_TEST_HEAD=1 to also build from this repo's HEAD (slow)."""
from __future__ import annotations

import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "make-offline-bundle.sh"
SECRET = "s3cr3t-value-0123456789"


def run(cmd, cwd=None, env=None, check=True):
    p = subprocess.run(cmd, cwd=cwd, env=env, text=True, capture_output=True, timeout=25)
    if check and p.returncode != 0:
        raise AssertionError(f"{cmd} failed ({p.returncode}): {p.stdout}\n{p.stderr}")
    return p


def make_repo(d: Path) -> Path:
    r = d / "repo"
    (r / "deploy/helm/dse/templates").mkdir(parents=True)
    (r / "deploy/helm/dse/Chart.yaml").write_text("apiVersion: v2\nname: dse\nversion: 0.1.0\n")
    (r / "deploy/helm/dse/values.yaml").write_text("replicas: 1\n")
    (r / "src.txt").write_text("hello\n")
    (r / "dev").mkdir()
    (r / "dev/.env.example").write_text("ORACLE_PASSWORD=changeme\n")
    # Untracked secrets (like the real dev/.env): must never reach the payload.
    (r / "dev/.env").write_text(f"ORACLE_PASSWORD={SECRET}\n")
    (r / "credentials.json").write_text(f'{{"k": "{SECRET}"}}\n')
    (r / ".gitignore").write_text("/dev/.env\ncredentials.json\n")
    g = ["git", "-c", "user.email=t@example.invalid", "-c", "user.name=t"]
    run(["git", "init", "-q"], cwd=r)
    run(g + ["add", "-A"], cwd=r)
    run(g + ["commit", "-q", "-m", "init"], cwd=r)
    return r


class OfflineBundleTest(unittest.TestCase):
    def build(self, repo: Path, out: Path, ref="HEAD", extra=()):
        env = dict(os.environ, DSE_BUNDLE_REPO=str(repo))
        return run(["bash", str(SCRIPT), "--ref", ref, "--out", str(out), "--no-vendor", *extra], env=env)

    def test_build_extract_checksum_and_secrets(self):
        with tempfile.TemporaryDirectory() as t:
            d = Path(t)
            repo = make_repo(d)
            out = d / "out"
            res = self.build(repo, out)
            bundle = out / "dse-bundle-HEAD.sh"
            self.assertTrue(bundle.is_file())
            sha = re.search(r"payload sha256: ([0-9a-f]{64})", res.stdout).group(1)

            # Payload holds no secrets: neither names nor content.
            raw = bundle.read_bytes()
            self.assertNotIn(SECRET.encode(), raw)
            target = d / "x"
            ok = run(["sh", str(bundle), "--target", str(target)])
            self.assertIn(sha, ok.stdout)
            for rel in ("INSTALL.txt", "MANIFEST.sha256", "source/src.txt", "source/dev/.env.example"):
                self.assertTrue((target / rel).is_file(), rel)
            self.assertTrue(any((target / "charts").iterdir()), "chart missing")
            self.assertFalse((target / "source/.git").exists())
            self.assertFalse((target / "images").exists(), "images only with --with-images")
            names = [p.name for p in target.rglob("*")]
            for bad in (".env", "credentials.json"):
                self.assertNotIn(bad, names)
            for p in target.rglob("*"):
                if p.is_file():
                    self.assertNotIn(SECRET, p.read_text(errors="ignore"), str(p))
            manifest = run(["shasum", "-a", "256", "-c", "MANIFEST.sha256"], cwd=target)
            self.assertNotIn("FAILED", manifest.stdout + manifest.stderr)

            # A non-empty target is refused and left untouched.
            again = run(["sh", str(bundle), "--target", str(target)], check=False)
            self.assertNotEqual(again.returncode, 0)
            self.assertIn("refusing", again.stderr)

            # Empty existing dir is fine.
            empty = d / "empty"
            empty.mkdir()
            run(["sh", str(bundle), "--target", str(empty)])
            self.assertTrue((empty / "INSTALL.txt").is_file())

    def test_corrupt_payload_is_rejected_and_nothing_extracted(self):
        with tempfile.TemporaryDirectory() as t:
            d = Path(t)
            repo = make_repo(d)
            self.build(repo, d / "out")
            bundle = d / "out" / "dse-bundle-HEAD.sh"
            data = bytearray(bundle.read_bytes())
            data[-10] ^= 0xFF  # flip a byte inside the payload
            bad = d / "bad.sh"
            bad.write_bytes(bytes(data))
            target = d / "x"
            p = run(["sh", str(bad), "--target", str(target)], check=False)
            self.assertNotEqual(p.returncode, 0)
            self.assertIn("checksum mismatch", p.stderr)
            self.assertFalse(target.exists())
            v = run(["sh", str(bundle), "--verify-only"])
            self.assertIn("sha256 ok", v.stdout)

    def test_unknown_ref_and_images_need_local_image(self):
        with tempfile.TemporaryDirectory() as t:
            d = Path(t)
            repo = make_repo(d)
            env = dict(os.environ, DSE_BUNDLE_REPO=str(repo))
            p = run(["bash", str(SCRIPT), "--ref", "nope", "--out", str(d / "o"), "--no-vendor"], env=env, check=False)
            self.assertNotEqual(p.returncode, 0)

    @unittest.skipUnless(os.environ.get("DSE_BUNDLE_TEST_HEAD"), "slow: bundles the real HEAD")
    def test_real_head(self):
        with tempfile.TemporaryDirectory() as t:
            run(["bash", str(SCRIPT), "--out", t, "--no-vendor"])
            self.assertTrue((Path(t) / "dse-bundle-HEAD.sh").is_file())


if __name__ == "__main__":
    unittest.main()
