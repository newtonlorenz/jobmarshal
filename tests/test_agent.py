import json
import subprocess
import sys
import unittest

from jobmarshal.agent import assess


class AgentCheck(unittest.TestCase):
    def setUp(self):
        self.unit = "backup.service"
        self.job = {
            "unit": self.unit, "managed": True, "state": "scheduled", "queue": {},
            "systemd": {"LoadState": "loaded", "Type": "oneshot", "Restart": "no", "RemainAfterExit": "no"},
            "timers": [{"unit": "backup.timer", "target": "jobmarshal-request@backup.service", "active": "active"}],
        }
        self.dispatcher = {
            "unit": "jobmarshal.service", "managed": False, "state": "scheduled",
            "timers": [{"unit": "jobmarshal.timer", "active": "active"}],
        }
        self.snapshot = {"host": "worker", "checked_at": 2000, "jobs": [self.dispatcher, self.job]}

    def check(self, **row):
        self.job["queue"] = row
        return assess(self.snapshot, [self.unit], 600)

    def test_wait_and_programmed_retry_are_not_failures(self):
        result = self.check(state="queued", requested_at=1800, reason="lock: /srv", events=[{"sequence": 12}])
        self.assertEqual(result["issues"], [])
        self.assertEqual(result["decisions"][0]["sequence"], 12)
        self.assertEqual(result["decisions"][0]["action"], "wait")
        self.job["state"] = "failed"
        self.assertEqual(self.check(state="retry_wait", requested_at=100, retry_at=2100)["issues"], [])
        self.assertEqual(self.check(state="retry_wait", requested_at=100, retry_at=1400)["issues"][0]["problem"],
                         "inspect_wait")

    def test_pause_suppresses_wait_alarm_but_not_ambiguous_dispatch(self):
        self.assertEqual(self.check(state="queued", requested_at=100, paused=True)["issues"], [])
        for state, problem in (("uncertain", "inspect_receipt"), ("failed", "inspect_failure")):
            self.assertEqual(self.check(state=state, paused=True)["issues"][0]["problem"], problem)

    def test_progress_threshold_needs_history_and_never_orders_a_restart(self):
        row = dict(state="running", started_at=600)
        self.assertEqual(self.check(**row, successful_durations=[10, 20])["issues"], [])
        self.assertEqual(self.check(**row, successful_durations=[10, 20, 700])["issues"], [])
        result = self.check(**row, successful_durations=[10, 20, 30])
        self.assertEqual(result["decisions"][0]["action"], "inspect_progress")
        self.assertEqual(result["issues"][0]["problem"], "inspect_progress")

    def test_completion_requires_workload_evidence(self):
        result = self.check(state="succeeded", last_run={"duration_seconds": 567})
        self.assertEqual(result["decisions"][0]["action"], "verify_output")
        self.assertEqual(result["decisions"][0]["last_run"]["duration_seconds"], 567)

    def test_lost_ownership_and_failed_dispatcher(self):
        self.job["timers"][0]["target"] = self.unit
        self.dispatcher["timers"][0]["active"] = "inactive"
        self.dispatcher["state"] = "failed"
        self.assertEqual({i["problem"] for i in self.check()["issues"]},
                         {"dispatcher_timer_inactive", "dispatcher_failed", "no_active_request_timer", "bypasses_queue"})
        self.job["managed"] = False
        self.assertIn({"unit": self.unit, "problem": "expected_job_unmanaged"}, self.check()["issues"])

    def test_legacy_dispatcher_requires_opt_in_and_matching_request_units(self):
        self.dispatcher["unit"] = "jobharbour.service"
        self.dispatcher["timers"][0]["unit"] = "jobharbour.timer"
        self.job["timers"][0]["target"] = "jobharbour-request@backup.service"
        self.assertTrue(self.check()["issues"])
        self.assertEqual(assess(self.snapshot, [self.unit], 600, legacy=True)["issues"], [])
        self.job["timers"][0]["target"] = "jobmarshal-request@backup.service"
        result = assess(self.snapshot, [self.unit], 600, legacy=True)
        self.assertIn("bypasses_queue", {issue["problem"] for issue in result["issues"]})

    def test_unavailable_input_is_machine_readable_and_distinct(self):
        process = subprocess.run([sys.executable, "-m", "jobmarshal", "agent-check", "--host=-bad"],
                                 capture_output=True, text=True)
        self.assertEqual(process.returncode, 2)
        self.assertIsNone(json.loads(process.stdout)["issues"])


class History(unittest.TestCase):
    def setUp(self):
        import tempfile
        from pathlib import Path
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.row = {"events": []}
        self.job = {"unit": "work.service", "managed": True, "queue": self.row}
        self.now = 1800000000

    def append(self, state, offset, attempt=0):
        self.row["events"].append({"sequence": len(self.row["events"]) + 1, "state": state,
                                   "at": self.now + offset, "attempt": attempt})

    def observe(self, offset=0):
        from jobmarshal.history import observe
        return observe(self.directory, {"host": "node", "checked_at": self.now + offset,
                                        "jobs": [self.job]})["work.service"]

    def test_request_cohorts_include_waits_and_do_not_double_count_pause_or_retry(self):
        self.append("queued", -300)
        self.append("queued", -270)
        self.append("starting", -250, 1)
        self.append("retry_wait", -230, 1)
        self.append("starting", -200, 2)
        self.append("succeeded", -100, 2)
        self.append("succeeded", -95, 2)
        self.append("queued", -80)
        summary = self.observe()
        self.assertEqual(self.observe(), summary)
        current = summary["last_7_days"]
        self.assertEqual(current["requests"], 2)
        self.assertEqual(current["success_fraction"], 0.5)
        self.assertEqual(current["extra_attempts"], 1)
        self.assertEqual(current["first_attempt_successes"], 0)
        self.assertEqual(current["max_first_wait_seconds"], 50)
        self.assertEqual(summary["outstanding_seconds"], 80)
        self.assertIsNone(summary["previous_7_days"]["success_fraction"])
        self.assertFalse(summary["full_coverage"])
        self.append("starting", 20, 1)
        self.append("failed", 30, 1)
        self.row["events"] = self.row["events"][-2:]
        after = self.observe(8 * 86400)
        self.assertEqual(after["previous_7_days"]["failed"], 1)
        self.assertEqual(after["previous_7_days"]["requests"], 2)
        self.assertEqual(after["last_7_days"]["requests"], 0)

    def test_gap_is_visible_and_ambiguous_dispatch_remains_counted_after_resolution(self):
        self.append("queued", -100)
        self.append("uncertain", -90, 1)
        self.append("queued", -70)
        self.append("succeeded", -40, 1)
        self.assertEqual(self.observe()["last_7_days"]["uncertain"], 1)
        self.row["events"] = [{"sequence": 50, "state": "queued", "at": self.now, "attempt": 0}]
        self.assertEqual(self.observe()["gap_at"], self.now)
        self.row["events"].clear()
        with self.assertRaises(ValueError):
            self.observe()

    def test_adopt_running_job_and_retain_it_through_a_quiet_period(self):
        self.append("running", -40, 1)
        self.row.update(requested_at=self.now - 100, started_at=self.now - 90, attempts=1)
        self.assertEqual(self.observe()["last_7_days"]["max_first_wait_seconds"], 10)
        self.assertGreater(self.observe(16 * 86400)["outstanding_seconds"], 14 * 86400)
