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

    def test_freshness_survives_failure_and_flags_unknown_proof(self):
        self.job["policy"] = {"freshness_seconds": 600}
        self.assertEqual(self.check()["issues"][0]["problem"], "output_age_unknown")
        ok = self.check(state="succeeded", last_run={"verification": "verified", "completed_at": 1400})
        self.assertEqual(ok["issues"], [])
        self.assertEqual(ok["decisions"][0]["output_age_seconds"], 600)
        stale = self.check(state="running", started_at=1900, last_verified_at=1300)
        self.assertEqual(stale["issues"][0]["problem"], "stale_output")
        self.assertEqual(stale["decisions"][0]["overdue_seconds"], 100)
        self.assertEqual(self.check(last_verified_at=2020)["issues"][0]["problem"], "output_age_unknown")
        self.assertEqual(self.check(state="succeeded", last_run={"verification": "exit_only",
                                                               "completed_at": 1950})["issues"][0]["problem"],
                         "output_age_unknown")

    def test_a_forecast_does_not_raise_an_incident_or_change_backoff(self):
        self.job["policy"] = {"freshness_seconds": 600, "priority": 95, "freshness_boost": 20,
                              "receipt": {"path": "/out"}}
        runs = [{"state": "succeeded", "duration_seconds": n, "verification": "verified"}
                for n in (20, 40, 60)]
        report = self.check(state="retry_wait", retry_at=2030, requested_at=1800,
                            last_verified_at=1500, recent_runs=runs)
        self.assertEqual(report["issues"], [])
        decision = report["decisions"][0]
        self.assertEqual(decision["action"], "wait")
        self.assertEqual(decision["freshness"], {"samples": 3, "runtime_budget_seconds": 75,
                         "backoff_seconds": 30, "deadline_at": 2100, "slack_seconds": -5, "priority_boost": 5})

    def test_failed_decision_storage_preserves_live_advice(self):
        result = self.check(state="queued", requested_at=1800, log_error=True)
        self.assertEqual(result["issues"][0]["problem"], "decision_log_unavailable")
        self.assertEqual(result["decisions"][0]["action"], "wait")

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

    def test_tracks_removed_work_and_flags_a_cycle_without_waiting_an_hour(self):
        self.assertEqual(self.check(state="queued", requested_at=2000,
                         reason="cyclic dependency or protected timer")["issues"][0]["problem"], "inspect_policy")
        self.job["managed"] = False
        self.job["queue"] = {"state": "uncertain"}
        self.assertEqual(assess(self.snapshot, [], 600)["issues"][0]["problem"], "unmanaged_request")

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

    def test_external_output_checks_keep_only_selected_states(self):
        import io
        import tempfile
        from contextlib import redirect_stdout
        from pathlib import Path
        from unittest.mock import patch
        from jobmarshal.__main__ import main

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "monitor.json"
            args = ["jobmarshal", "agent-check", "--host", "worker", "--health-report", str(path),
                    "--require-health", self.unit + "/output", "--health-max-age", "60"]

            def run():
                output = io.StringIO()
                with patch("sys.argv", args), patch("jobmarshal.remote.ssh", return_value=self.snapshot), \
                        redirect_stdout(output):
                    status = main()
                self.assertNotIn("sensitive", output.getvalue())
                return status, json.loads(output.getvalue())

            item = {"key": "output", "state": "ok", "message": "sensitive"}
            report = {"host": "worker", "checked_at": "1970-01-01T00:32:20Z",
                      "findings": [item, {"key": "sensitive", "state": "alert"}]}
            self.assertEqual(run()[0], 2)
            path.write_text(json.dumps(report))
            self.assertEqual(run()[0], 0)
            target = path.with_suffix(".source")
            path.rename(target)
            path.symlink_to(target)
            self.assertEqual(run()[0], 2)
            path.unlink()
            target.rename(path)
            for host in (None, "sensitive"):
                path.write_text(json.dumps({**report, "host": host}))
                code, data = run()
                self.assertEqual((code, data["health"][0]["state"]), (2, "wrong_host"))
            path.write_text(json.dumps(report).replace('"state": "ok"', '"state": "alert", "state": "ok"'))
            self.assertEqual(run()[0], 2)
            item["state"] = "alert"
            path.write_text(json.dumps(report))
            code, data = run()
            self.assertEqual((code, data["issues"][0]["problem"]), (1, "output_alert"))
            self.assertEqual(data["decisions"], self.check()["decisions"])
            for change, state in [
                    ({"checked_at": "1970-01-01T00:32:19Z"}, "stale"),
                    ({"checked_at": "1970-01-01T00:33:21Z"}, "future"),
                    ({"checked_at": "1970-01-01T00:32:20"}, "unavailable"),
                    ({"findings": [item, item]}, "unknown"),
                    ({"findings": []}, "missing"),
                    ({"findings": [{"key": "output", "state": "sensitive"}]}, "unknown")]:
                path.write_text(json.dumps({**report, **change}))
                code, data = run()
                self.assertEqual((code, data["health"][0]["state"]), (2, state))
            path.write_text(json.dumps(report))
            args.extend(["--require-health", "absent.service/output"])
            code, data = run()
            self.assertEqual(code, 2)
            self.assertEqual([row["state"] for row in data["health"]], ["alert", "missing_unit"])
            self.assertEqual([row["problem"] for row in data["issues"]], ["output_alert", "output_unknown"])
            del args[-2:]
            for raw in ("sensitive", json.dumps(report) + " " * 1048576):
                path.write_text(raw)
                self.assertEqual(run()[0], 2)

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

    def test_completed_utc_dates_survive_event_rollover_and_exclude_today(self):
        from datetime import datetime, timezone

        self.now = int(datetime(2027, 1, 15, tzinfo=timezone.utc).timestamp())
        self.row["events"] = [{"sequence": 900, "state": "queued", "at": self.now, "attempt": 0}]
        self.row["daily"] = {
            f"2027-01-{day:02d}": {"requests": 100, "succeeded": 90, "verified": 88,
                                  "exit_only": 2, "failed": 6, "deferred": 2, "uncertain": 1,
                                  "first_attempt_successes": 80, "attempts": 110,
                                  "first_wait_seconds": 400, "coalesced": 12}
            for day in range(1, 15)
        }
        self.row["daily"]["2027-01-15"] = {"requests": 42, "queue_deadline_misses": 9}
        self.row["daily"]["2027-01-14"]["queue_deadline_misses"] = 2
        self.row["daily"]["2027-01-08"]["queue_deadline_misses"] = 1
        self.row["daily"]["2026-12-31"] = {"requests": 123}
        self.row["daily"]["2027-01-01"] = {"requests": 100, "succeeded": 100}
        report = self.observe()
        self.assertFalse(report["full_coverage"])
        self.assertEqual(report["gap_at"], self.now)
        daily = report["daily_windows"]
        self.assertTrue(daily["full_coverage"])
        current = daily["last_7_days"]
        self.assertEqual((current["start"], current["end_exclusive"]), ("2027-01-08", "2027-01-15"))
        self.assertEqual((current["requests"], current["succeeded"], current["verified"]), (700, 630, 616))
        self.assertEqual(current["success_fraction"], 0.9)
        self.assertEqual(current["outstanding"], 7)
        self.assertEqual((current["attempts"], current["coalesced"], current["first_wait_seconds"]), (770, 84, 2800))
        self.assertEqual(current["queue_deadline_misses"], 3)
        self.assertEqual(daily["previous_7_days"]["queue_deadline_misses"], 0)
        self.assertEqual(daily["previous_7_days"]["succeeded"], 640)
        self.assertEqual(self.observe(86399)["daily_windows"], daily)
        self.assertEqual(self.observe(86400)["daily_windows"]["last_7_days"]["requests"], 642)

    def test_sparse_and_absent_daily_history_are_explicitly_partial(self):
        from datetime import datetime, timezone

        self.now = int(datetime(2027, 1, 15, tzinfo=timezone.utc).timestamp())
        empty = self.observe()["daily_windows"]
        self.assertFalse(empty["full_coverage"])
        self.assertIsNone(empty["last_7_days"]["success_fraction"])
        self.row["daily"] = {"2027-01-09": {"requests": 2, "succeeded": 1, "failed": 1},
                             "2027-01-07": {"succeeded": 1}}
        daily = self.observe()["daily_windows"]
        self.assertFalse(daily["full_coverage"])
        self.assertEqual(daily["last_7_days"]["days_present"], 1)
        self.assertEqual(daily["last_7_days"]["success_fraction"], 0.5)
        self.assertFalse(daily["last_7_days"]["full_coverage"])
        self.assertIsNone(daily["previous_7_days"]["success_fraction"])
        self.assertIsNone(daily["previous_7_days"]["outstanding"])

    def test_merged_trigger_after_rotation_is_not_a_dispatch_timestamp(self):
        # The owner finished before the snapshot, so its live started_at is gone.
        owner = self.now - 200
        self.row["events"] = [
            {"sequence": 60, "state": "starting", "at": owner + 80, "attempt": 1,
             "requested_at": owner, "coalesced": True},
            {"sequence": 61, "state": "succeeded", "at": owner + 90, "attempt": 1,
             "requested_at": owner, "verification": "verified"},
            {"sequence": 62, "state": "queued", "at": self.now, "attempt": 0,
             "requested_at": self.now},
        ]
        current = self.observe()["last_7_days"]
        self.assertEqual((current["requests"], current["verified"]), (2, 1))
        self.assertIsNone(current["max_first_wait_seconds"])

    def test_rotated_merged_event_preserves_owner_wait(self):
        from jobmarshal import queue
        owner = self.now - 200
        self.row.update(state="starting", attempts=1, requested_at=owner, started_at=owner + 7)
        for offset in range(80, 120):
            queue.record(self.job["unit"], self.row, owner + offset, coalesced=True)
        self.row.update(state="succeeded", finished_at=owner + 130)
        queue.record(self.job["unit"], self.row, owner + 130)
        self.row.update(queue.new_request(self.row, self.now))
        self.row.pop("started_at")
        queue.record(self.job["unit"], self.row, self.now)
        current = self.observe()["last_7_days"]
        self.assertEqual(current["max_first_wait_seconds"], 7)
        self.assertEqual((current["requests"], current["succeeded"]), (2, 1))

    def test_rollover_preserves_request_identity_for_continuing_and_replaced_holds(self):
        self.row.update(requested_at=self.now - 200, attempts=0)
        self.append("queued", -200)
        self.observe()
        self.row["events"] = [{"sequence": 60, "state": "queued", "at": self.now, "attempt": 0}]
        report = self.observe()
        self.assertEqual(report["outstanding_seconds"], 200)
        self.assertEqual(report["last_7_days"]["requests"], 1)
        self.assertEqual(report["gap_at"], self.now)
        self.row["events"] = [
            {"sequence": 110, "state": "queued", "at": self.now + 50, "attempt": 0, "requested_at": self.now + 5},
            {"sequence": 111, "state": "succeeded", "at": self.now + 60, "attempt": 1, "requested_at": self.now + 5},
            {"sequence": 112, "state": "queued", "at": self.now + 90, "attempt": 0, "requested_at": self.now + 90},
        ]
        self.row["requested_at"] = self.now + 90
        report = self.observe(100)
        self.assertEqual(report["outstanding_seconds"], 10)
        self.assertEqual(report["last_7_days"]["outstanding"], 1)
        self.assertEqual(report["last_7_days"]["succeeded"], 1)
        self.assertEqual(report["last_7_days"]["requests"], 2)
        self.assertFalse(report["full_coverage"])
