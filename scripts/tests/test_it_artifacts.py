import contextlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("it_artifacts", Path(__file__).parents[1] / "it-artifacts.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class ArtifactSelection(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        binary = root / "test with spaces"
        binary.write_text("#!/bin/sh\nexit 0\n")
        binary.chmod(0o700)
        self.index = root / "index.json"
        self.index.write_text(json.dumps({"platform": "host", "artifacts": [
            {"package": "a", "target": "live", "path": str(binary)},
            {"package": "b", "target": "other", "path": str(binary)},
        ]}))
        self.patch = patch.object(runner, "index_path", return_value=self.index)
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def test_selects_package_target_and_preserves_libtest_options(self):
        with patch.object(runner.subprocess, "run") as run:
            run.return_value.returncode = 0
            self.assertEqual(runner.execute("host", ["-p", "a", "--test", "l*", "--", "--exact", "case"]), 0)
            self.assertEqual(len(run.call_args_list), 1)
            self.assertEqual(run.call_args.args[0][1:], ["--exact", "case"])

    def test_failure_is_propagated(self):
        with patch.object(runner.subprocess, "run") as run:
            run.return_value.returncode = 101
            self.assertEqual(runner.execute("host", ["-p", "a", "--test", "*"]), 1)

    def test_missing_selection_refused(self):
        with self.assertRaises(SystemExit):
            runner.execute("host", ["-p", "absent", "--test", "*"])

    def test_wrong_platform_refused(self):
        with self.assertRaises(AssertionError):
            runner.execute("linux", ["-p", "a", "--test", "*"])

    def test_shell_quotes_paths_and_preserves_failure_collection(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            runner.execute("host", ["-p", "a", "--test", "*", "--", "--exact"], shell=True)
        self.assertIn("'test", output.getvalue().replace(self.temp.name + "/", ""))
        self.assertIn('exit "$failed"', output.getvalue())
        self.assertIn("--exact", output.getvalue())


if __name__ == "__main__":
    unittest.main()
