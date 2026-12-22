"""Fast tests for scripts/guard.sh, the busy check of it.sh / matrix.sh and friends."""
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

GUARD = Path(__file__).parents[1] / "guard.sh"


class Guard(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = Path(self.temp.name).resolve() / "repo"
        self.repo.mkdir()
        self.other = Path(self.temp.name).resolve() / "other"
        self.other.mkdir()
        git = ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", str(self.repo)]
        subprocess.run(["git", "init", "-q", str(self.repo)], check=True)
        subprocess.run([*git, "commit", "-q", "--allow-empty", "-m", "x"], check=True)
        self.sibling = Path(self.temp.name).resolve() / "sibling-worktree"
        subprocess.run([*git, "worktree", "add", "-q", str(self.sibling)], check=True)
        self.lock = Path(self.temp.name).resolve() / "machine-lock"
        self.procs = []
        self.addCleanup(self.kill_all)

    def kill_all(self):
        for p in self.procs:
            p.kill()
            p.wait()

    def run_guard(self, wrapper="", lock_only=False):
        """Run `dse_guard` in a fresh bash; `wrapper` is the text of the bash -c string before it."""
        script = f'{wrapper}source "{GUARD}"; dse_guard "{self.repo}" busy; echo ok'
        return subprocess.run(
            ["bash", "-c", script],
            env={**os.environ, "DSE_IT_LOCK_DIR": str(self.lock), **({"DSE_GUARD_LOCK_ONLY": "1"} if lock_only else {})},
            capture_output=True,
            text=True,
            timeout=20,
        )

    def spawn_cargo(self, cwd):
        """A process named `cargo` (what `pgrep -x cargo` sees) running in `cwd`."""
        binary = Path(self.temp.name) / f"bin-{len(self.procs)}" / "cargo"
        binary.parent.mkdir()
        binary.symlink_to("/bin/sleep")  # a copy is killed by macOS code signing
        proc = subprocess.Popen([str(binary), "30"], cwd=cwd)
        self.procs.append(proc)
        time.sleep(0.3)
        return proc

    def test_ancestor_with_runner_text_in_argv_is_not_busy(self):
        # The caller's own wrapper mentions the runner; so does a sibling waiter script.
        waiter = subprocess.Popen(
            ["bash", "-c", "sleep 30", "scripts/it.sh", "--chunk", "x"], cwd=self.repo
        )
        self.procs.append(waiter)
        out = self.run_guard("# scripts/it.sh --chunk x run-oracle-it\n")
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("ok", out.stdout)

    def test_cargo_of_another_repo_is_not_busy_but_ours_is(self):
        self.spawn_cargo(self.other)
        self.assertEqual(self.run_guard().returncode, 0, "unrelated repo/rust-analyzer cargo")
        ours = self.spawn_cargo(self.repo)
        out = self.run_guard()
        self.assertEqual(out.returncode, 1)
        self.assertIn(f"pid {ours.pid}", out.stderr)

    def test_runner_in_a_sibling_worktree_is_busy(self):
        # Worktrees share the live backends, so a runner in any checkout blocks this one.
        theirs = self.spawn_cargo(self.sibling)
        out = self.run_guard()
        self.assertEqual(out.returncode, 1)
        self.assertIn(f"pid {theirs.pid}", out.stderr)

    def test_lock_is_machine_wide_across_worktrees(self):
        holder = subprocess.Popen(
            ["bash", "-c", f'source "{GUARD}"; dse_guard "{self.sibling}" busy; echo held; sleep 30'],
            env={**os.environ, "DSE_IT_LOCK_DIR": str(self.lock), "DSE_GUARD_LOCK_ONLY": "1"},
            stdout=subprocess.PIPE,
            text=True,
        )
        self.procs.append(holder)
        self.assertEqual(holder.stdout.readline().strip(), "held")
        self.assertEqual(self.run_guard(lock_only=True).returncode, 1)

    def test_second_live_runner_is_busy_and_lock_is_released_on_exit(self):
        holder = subprocess.Popen(
            [
                "bash",
                "-c",
                f'source "{GUARD}"; dse_guard "{self.repo}" busy; echo held; sleep 30',
            ],
            env={**os.environ, "DSE_IT_LOCK_DIR": str(self.lock), "DSE_GUARD_LOCK_ONLY": "1"},
            stdout=subprocess.PIPE,
            text=True,
        )
        self.procs.append(holder)
        self.assertEqual(holder.stdout.readline().strip(), "held")
        out = self.run_guard(lock_only=True)
        self.assertEqual(out.returncode, 1)
        self.assertIn("busy", out.stderr)
        holder.kill()
        holder.wait()
        self.assertEqual(self.run_guard(lock_only=True).returncode, 0, "dead owner's lock is reclaimed")

    def test_stale_lock_is_reclaimed(self):
        self.lock.mkdir(parents=True)
        dead = subprocess.Popen(["true"])
        dead.wait()
        (self.lock / "pid").write_text(f"{dead.pid}\n")
        (self.lock / "started").write_text("Mon Jan  1 00:00:00 2001\n")
        self.assertEqual(self.run_guard(lock_only=True).returncode, 0)
        # A live PID with a different start time (PID reuse) is stale too.
        self.lock.mkdir(parents=True, exist_ok=True)
        live = subprocess.Popen(["sleep", "30"])
        self.procs.append(live)
        (self.lock / "pid").write_text(f"{live.pid}\n")
        (self.lock / "started").write_text("Mon Jan  1 00:00:00 2001\n")
        self.assertEqual(self.run_guard(lock_only=True).returncode, 0)

    def test_lock_held_by_an_ancestor_does_not_block_a_child_runner(self):
        script = (
            f'source "{GUARD}"; dse_guard "{self.repo}" busy; '
            f'bash -c \'source "{GUARD}"; dse_guard "{self.repo}" busy; echo child-ok\''
        )
        out = subprocess.run(
            ["bash", "-c", script],
            env={**os.environ, "DSE_IT_LOCK_DIR": str(self.lock), "DSE_GUARD_LOCK_ONLY": "1"},
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("child-ok", out.stdout)


if __name__ == "__main__":
    unittest.main()
