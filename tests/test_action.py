"""Run the composite action's Bash step offline with deterministic runner samples."""

import os
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = textwrap.dedent((ROOT / "action.yml").read_text().split("run: |\n", 1)[1])


class WorkerAction(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.workspace = Path(directory.name)
        self.output = self.workspace / "outputs"
        self.output.touch()
        # A caller's checkout may contain a different package with the same name.
        (self.workspace / "jobmarshal.py").write_text("raise Exception('loaded caller code')")
        self.root = self.workspace / "action path"
        package = self.root / "jobmarshal"
        package.mkdir(parents=True)
        (package / "__init__.py").touch()
        (package / "coordination.py").write_text(textwrap.dedent("""
            import os
            readings = iter(os.environ["SAMPLES"].split(","))
            def worker_capacity(maximum, worker, reserve):
                assert (maximum, worker, reserve) == (3, 220, 512)
                slots = int(next(readings))
                return dict(workers=slots, available_mib=None if slots < 0 else 952,
                            cpu_slots=4, memory_slots=slots)
        """))

    def invoke(self, samples, **overrides):
        env = dict(os.environ, GITHUB_ACTION_PATH=str(self.root), GITHUB_OUTPUT=str(self.output),
                   PYTHONPATH=str(self.workspace), SAMPLES=samples, MAX_WORKERS="3",
                   WORKER_MIB="220", RESERVE_MIB="512", WAIT_SECONDS="0")
        env.update(overrides)
        return subprocess.run(["bash", "-eo", "pipefail", "-c", SCRIPT], cwd=self.workspace,
                              env=env, text=True, capture_output=True, timeout=5)

    def test_waits_then_exports_integers_from_action_checkout(self):
        result = self.invoke("0,2", WAIT_SECONDS="1")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(dict(line.split("=") for line in self.output.read_text().splitlines()),
                         {"workers": "2", "cpu-slots": "4", "memory-slots": "2",
                          "available-mib": "952", "samples": "2"})

    def test_never_exports_an_unusable_count(self):
        for samples, overrides, reason in [
            ("0", {}, "No worker fits after 1"),
            ("0,0", {"WAIT_SECONDS": "1"}, "No worker fits after 2"),
            ("-1", {"WAIT_SECONDS": "300"}, "memory readings unavailable"),
            ("2", {"WAIT_SECONDS": "301"}, "between 0 and 300"),
            ("2", {"WAIT_SECONDS": "-1"}, "between 0 and 300"),
            ("2", {"WORKER_MIB": "1\nworkers=8"}, "must be integers"),
            ("2", {"MAX_WORKERS": ""}, "must be integers"),
            ("2", {"GITHUB_ACTION_PATH": str(ROOT), "MAX_WORKERS": "0"}, "positive worker"),
        ]:
            with self.subTest(samples=samples, overrides=overrides):
                result = self.invoke(samples, **overrides)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reason, result.stderr)
                self.assertEqual(self.output.read_text(), "")
