"""Reproduce the public offline example from a source checkout."""

from pathlib import Path
import subprocess
import sys
import unittest


class Demo(unittest.TestCase):
    def run_demo(self, *args):
        return subprocess.check_output(
            [sys.executable, "-S", "-m", "examples.demo", *args],
            cwd=Path(__file__).resolve().parents[1], text=True, timeout=10,
        )

    def test_readme_example(self):
        output = self.run_demo()
        self.assertIn("lane occupied: database", output)
        self.assertRegex(output, r"index\.service\s+eligible")
        self.assertIn("Round-robin 90s  /  JobMarshal 60s", output)

    def test_lower_memory_and_an_extra_runner(self):
        output = self.run_demo("--memory-mib", "2048", "--runners", "3")
        self.assertRegex(output, r"index\.service\s+hold\s+predicted memory demand")
        self.assertIn("Round-robin 70s  /  JobMarshal 50s", output)
