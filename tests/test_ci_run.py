import json
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from jobmarshal.ci_run import execute, snapshot


def task(program, **options):
    return {"id": "test.module", "argv": [sys.executable, "-c", program], **options}


class Runner(unittest.TestCase):
    def test_measures_the_individual_command_and_keeps_stdout_machine_readable(self):
        script = """
import json,sys
from jobmarshal.ci_run import execute
task = {"id": "build", "argv": [sys.executable, "-c", "import sys; m = bytearray(8388608); print('log'); print('err', file=sys.stderr)"]}
print(json.dumps(execute(task, "demo")))
"""
        completed = subprocess.run([sys.executable, "-c", script], capture_output=True, check=True, text=True)
        self.assertIn("log", completed.stderr)
        self.assertIn("err", completed.stderr)
        result = json.loads(completed.stdout)
        self.assertNotIn("argv", result)
        self.assertEqual((result["status"], result["exit_code"]), ("passed", 0))
        self.assertGreater(result["seconds"], 0)
        self.assertGreaterEqual(result["memory_mib"], 8)
        self.assertGreaterEqual(result["cpu_seconds"], 0)

    def test_no_shell_and_no_stdin(self):
        argv = task("import sys; sys.exit(0 if sys.argv[1] == '$HOME && false' and not sys.stdin.read() else 1)")
        argv["argv"].append("$HOME && false")
        self.assertEqual(execute(argv, "one")["status"], "passed")

    def test_test_failure_crash_and_launch_error_are_distinct(self):
        failure = execute(task("raise SystemExit(4)"), "east")
        self.assertEqual((failure["status"], failure["exit_code"]), ("failed", 4))
        crash = execute(task("import os,signal; os.kill(os.getpid(), signal.SIGTERM)"), "east")
        self.assertEqual((crash["status"], crash["exit_code"]), ("error", -signal.SIGTERM))
        error = execute({"id": "gone", "argv": ["/missing/private-data"]}, "one")
        self.assertEqual((error["status"], error["reason"]), ("error", "launch_failed"))
        self.assertNotIn("private-data", json.dumps(error))

    def test_rejects_bad_local_commands_and_intervals(self):
        for bad in ({"argv": []}, {"argv": "not a vector"}, {"argv": ["", "arg"]},
                    {"argv": ["a", 9]}, {"argv": ["a", "x\x00"]}, {"timeout_seconds": False},
                    {"timeout_seconds": float("nan")}, {"id": "../sibling"}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                execute({**task("pass"), **bad}, "one")
        with self.assertRaises(ValueError):
            execute(task("pass"), "one", interval=0)

    def test_worker_cancellation_does_not_leave_the_task_running(self):
        # The task asks the worker to stop after the worker has installed the group guard.
        script = """
import sys
from jobmarshal.ci_run import execute
program = "import os,signal,time; os.kill(os.getppid(),signal.SIGTERM); time.sleep(20)"
execute({"id": "cancel", "argv": [sys.executable, "-c", program]}, "one")
"""
        # A surviving child would keep the captured stderr pipe open for 20 seconds.
        completed = subprocess.run([sys.executable, "-c", script], capture_output=True, timeout=6)
        self.assertEqual(completed.returncode, 128 + signal.SIGTERM)

    def test_timeout_stops_the_process_group_including_a_detached_stdio_child(self):
        with tempfile.TemporaryDirectory() as root:
            marker = Path(root) / "leaked"
            child = f"import time; time.sleep(1.1); open({str(marker)!r},'w').close()"
            program = ("import sys, subprocess, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                       f"subprocess.Popen([sys.executable, '-c', {child!r}]); time.sleep(20)")
            result = execute(task(program, timeout_seconds=.4), "east")
            self.assertEqual((result["status"], result["reason"]), ("error", "timeout"))
            self.assertLess(result["seconds"], 3)
            time.sleep(1.15)
            self.assertFalse(marker.exists())

    def test_ownership_checked_before_launch_and_during_execution(self):
        calls = []

        def lost():
            calls.append(time.monotonic())
            raise RuntimeError("private reason")

        with tempfile.TemporaryDirectory() as root:
            marker = Path(root) / "started"
            command = task(f"open({str(marker)!r},'w').close(); import time; time.sleep(10)")
            result = execute(command, "one", heartbeat=lost)
            self.assertFalse(marker.exists())
            self.assertEqual(result["reason"], "heartbeat_lost")
            self.assertNotIn("private reason", json.dumps(result))

            def expire():
                if marker.exists():
                    lost()

            result = execute(command, "one", heartbeat=expire, interval=.1)
            self.assertTrue(marker.exists())
            self.assertEqual((result["status"], result["reason"]), ("error", "heartbeat_lost"))
            self.assertLess(result["seconds"], 4)
            self.assertEqual(len(calls), 2)

    def test_stalled_renewal_cannot_block_a_timeout(self):
        result = execute(task("pass", timeout_seconds=.3), "one", heartbeat=lambda: time.sleep(3), interval=.12)
        self.assertIn(result["reason"], ("heartbeat_lost", "timeout"))
        self.assertLess(result["seconds"], 2)


class ResourceSnapshot(unittest.TestCase):
    def test_host_snapshot_runs_locally_and_respects_slot_ceiling(self):
        result = snapshot("east", slots=1, reserve_mib=256, labels=("linux", "cache"))
        self.assertEqual(result["id"], "east")
        self.assertEqual(result["labels"], ["linux", "cache"])
        self.assertEqual(result["reserve_mib"], 256)
        self.assertLessEqual(result["slots"], 1)
        self.assertGreaterEqual(result["available_mib"], 0)
        self.assertAlmostEqual(result["checked_at"], time.time(), delta=5)

    def test_observed_capacity_and_pressure(self):
        with patch("jobmarshal.coordination.worker_capacity", return_value={"cpu_slots": 2, "available_mib": 700}), \
             patch("jobmarshal.systemd.resources", return_value={"io_full_avg60": 17, "memory_full_avg60": None}):
            result = snapshot("west", slots=12, reserve_mib=400, speed=2, cost_per_hour=.2)
            self.assertEqual(result["slots"], 2)
            self.assertEqual(result["available_mib"], 700)
            self.assertEqual(result["io_full_avg60"], 17)
            self.assertNotIn("memory_full_avg60", result)
            self.assertEqual(result["cost_per_hour"], .2)

    def test_zero_rate_and_absent_price_are_distinct(self):
        self.assertIsNone(snapshot("east", slots=2)["cost_per_hour"])
        self.assertIsNone(snapshot("east", slots=2, cost_per_hour=None)["cost_per_hour"])
        self.assertEqual(snapshot("east", slots=2, cost_per_hour=0)["cost_per_hour"], 0)
        for option in ({"slots": True}, {"slots": 2, "speed": float("inf")},
                       {"slots": 1, "labels": "wrong"}, {"slots": 1, "cost_per_hour": -1}):
            with self.subTest(option=option), self.assertRaises(ValueError):
                snapshot("east", **option)

    def test_zero_capacity_when_counters_are_missing(self):
        with patch("jobmarshal.coordination.worker_capacity", side_effect=ValueError("cgroup unavailable")):
            result = snapshot("west", slots=2)
            self.assertEqual(result["available_mib"], 0)
            self.assertEqual(result["slots"], 0)
