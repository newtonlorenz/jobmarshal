import json
import subprocess
import unittest
from unittest.mock import patch

from jobmarshal import telemetry


NOW = 1_800_000_000
UNIT = "export.service"
TARGET = "jobmarshal-request@" + UNIT


def event(kind, seconds_ago, unit=UNIT, **fields):
    row = {"MESSAGE_ID": kind, "__REALTIME_TIMESTAMP": str((NOW - seconds_ago) * 1_000_000),
           "UNIT": unit, **fields}
    return json.dumps(row).encode() + b"\n"


def failed(seconds_ago, result="timeout", unit=UNIT):
    return event(telemetry.UNIT_FAILED, seconds_ago, unit, UNIT_RESULT=result)


def started(seconds_ago, unit=UNIT):
    return event(telemetry.UNIT_STARTED, seconds_ago, unit, JOB_TYPE="start", JOB_RESULT="done")


class Journal(unittest.TestCase):
    def setUp(self):
        self.timer = {"unit": "export.timer", "target": TARGET, "active": "active", "last": (NOW - 600) * 1_000_000}
        self.job = {"unit": UNIT, "managed": True, "state": "scheduled", "timers": [self.timer], "queue": {}}

    def snapshot(self, failures=b"", activations=b""):
        def read(kind, start, end, limit):
            self.assertEqual((start, end), (NOW - 86400, NOW))
            return failures if kind == telemetry.UNIT_FAILED else activations

        jobs = [self.job]
        return {"jobs": jobs, "checked_at": NOW, **telemetry.collect(jobs, NOW, read, lambda start: start - 1)}

    def problems(self, *args):
        return [r["problem"] for r in telemetry.issues(self.snapshot(*args))]

    def test_counts_only_failure_results_and_successful_start_jobs(self):
        failures = failed(5000) + failed(3000) + failed(4500, "signal") + failed(4000, unit="other.service")
        activations = started(1000) + started(1300) + event(telemetry.UNIT_STARTED, 20, JOB_RESULT="failed")
        report = self.snapshot(failures, activations)
        self.assertEqual(report["activity"], {UNIT: {"failures": 3, "activations": 2, "last_failure_at": NOW - 3000,
                                                     "last_activation_at": NOW - 1000}})
        self.assertEqual([(i["result"], i["count"], i["later_activation"]) for i in report["incidents"]],
                         [("timeout", 2, True), ("signal", 1, True)])
        self.assertEqual(telemetry.issues(report), [])

    def test_short_retention_does_not_look_like_a_full_day(self):
        for boundary, expected in ((b"", "missing"), (b"bad", "unavailable"),
                                   (started(5), "unavailable"), (started(86412), "observed")):
            with self.subTest(expected=expected), patch("subprocess.run", side_effect=[
                subprocess.CompletedProcess([], 0, stdout=data)
                for data in (failed(20), started(10), boundary)
            ]) as runner:
                data = telemetry.collect([self.job], NOW)
                self.assertEqual(data["journal"]["boundary"], expected)
                self.assertEqual(data["journal"]["coverage"], "sampled" if expected == "observed" else "partial")
                self.assertEqual(data["incidents"][0]["count"], 1)
                command = runner.call_args.args[0]
                self.assertIn("--lines=1", command)
                self.assertIn("_PID=1", command)
                self.assertIn("--output-fields=MESSAGE_ID", command)
                self.assertIn(f"--until=@{NOW - 86400}", command)

    def test_boundary_timeout_preserves_failure_evidence(self):
        with patch("subprocess.run", side_effect=[
            subprocess.CompletedProcess([], 0, stdout=failed(30)),
            subprocess.CompletedProcess([], 0, stdout=b""),
            subprocess.TimeoutExpired("journalctl", 2),
        ]):
            data = telemetry.collect([self.job], NOW)
        self.assertEqual(data["journal"]["coverage"], "partial")
        self.assertEqual(data["journal"]["boundary"], "unavailable")
        self.assertEqual(data["activity"][UNIT]["failures"], 1)

    def test_missing_journal_and_partial_results(self):
        with patch("subprocess.run", side_effect=FileNotFoundError):
            data = telemetry.collect([self.job], NOW)
        self.assertEqual(data["journal"]["coverage"], "unknown")
        self.assertEqual(data["incidents"], [])
        with patch("subprocess.run", side_effect=[
            subprocess.CompletedProcess([], 0, stdout=failed(30)),
            subprocess.TimeoutExpired("journalctl", 5),
        ]) as runner:
            data = telemetry.collect([self.job], NOW)
        self.assertEqual(data["journal"]["coverage"], "partial")
        self.assertEqual(data["journal"]["unavailable"], ["activations"])
        self.assertEqual(data["activity"][UNIT]["failures"], 1)
        for call in runner.call_args_list:
            argv = call.args[0]
            self.assertIn("_PID=1", argv)
            self.assertIn("--system", argv)
            self.assertIn("--output-fields=MESSAGE_ID,UNIT,UNIT_RESULT,JOB_TYPE,JOB_RESULT", argv)
            self.assertTrue(any(s.startswith("--lines=") for s in argv))
            self.assertGreater(call.kwargs["timeout"], 0)

    def test_unrecognised_values_and_malformed_records_are_never_passed_through(self):
        report = self.snapshot(b"bad secret\n" + failed(20, "private text") + failed(40, ["secret"])
                               + failed(86401) + event(telemetry.UNIT_FAILED, 10, ["secret"]))
        self.assertEqual(report["journal"]["invalid"], 3)
        self.assertEqual(report["incidents"][0]["result"], "other")
        self.assertNotIn("private", json.dumps(report))
        self.assertNotIn("secret", json.dumps(report))

    def test_bound_and_partial_coverage_do_not_hide_failures(self):
        report = self.snapshot(failed(1) * (telemetry.LIMITS[telemetry.UNIT_FAILED] + 1), started(2))
        self.assertEqual(report["journal"]["truncated"], ["failures"])
        self.assertEqual(report["journal"]["coverage"], "partial")
        self.assertEqual(report["incidents"][0]["count"], telemetry.LIMITS[telemetry.UNIT_FAILED])
        self.assertFalse(report["incidents"][0]["later_activation"])

    def test_watch_requires_consistent_observations_and_flags_a_restart(self):
        service = {"ActiveState": "active", "SubState": "running", "NRestarts": "2",
                   "ExecMainStartTimestampMonotonic": "987"}
        self.job["systemd"] = service
        snapshot = self.snapshot()
        prior = telemetry.watch(snapshot, [UNIT], {})
        self.assertEqual(prior[UNIT]["status"], "observing")
        snapshot["checked_at"] += 310
        prior = telemetry.watch(snapshot, [UNIT], prior)
        self.assertEqual(prior[UNIT]["status"], "stable_process")
        self.assertEqual(prior[UNIT]["workload_progress"], "unverified")
        service.update(NRestarts="3")
        self.assertEqual(telemetry.watch(snapshot, [UNIT], prior)[UNIT]["status"], "restarted")
        snapshot["jobs"] = []
        self.assertEqual(telemetry.watch(snapshot, [UNIT], prior)[UNIT]["status"], "missing")

    def test_single_clean_cycle_requires_exact_process_and_both_manager_events(self):
        old, new = "a" * 32, "b" * 32
        service = self.job["systemd"] = dict(ActiveState="active", SubState="running", Restart="always",
                                             NRestarts="5", InvocationID=new, ExecMainStartTimestampMonotonic="456")
        prior = {UNIT: dict(checked_at=NOW - 90, active=True, invocation=old, restarts="4", start="123")}
        start = event(telemetry.UNIT_STARTED, 10, JOB_TYPE="start", JOB_RESULT="done", INVOCATION_ID=new)
        stop = event(telemetry.UNIT_SUCCEEDED, 25, INVOCATION_ID=old)
        snapshot = self.snapshot(activations=started(10))

        def status(records):
            with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, stdout=records)) as run:
                snapshot["clean_restarts"] = telemetry.clean_restarts([self.job], NOW)
                self.assertIn("UNIT=" + UNIT, run.call_args.args[0])
                self.assertIn("_PID=1", run.call_args.args[0])
            return telemetry.watch(snapshot, [UNIT], prior)[UNIT]["status"]

        self.assertEqual(status(start + stop), "clean_restart")
        for records in (start, stop, start + failed(20) + stop, start + stop + b"bad record",
                        start + stop.replace(old.encode(), b"c" * 32)):
            self.assertEqual(status(records), "restarted")
        service.update(NRestarts="6")
        self.assertEqual(status(start + stop), "restarted")
        service.update(NRestarts="5")
        snapshot["journal"]["coverage"] = "partial"
        self.assertEqual(status(start + stop), "restarted")
        snapshot = self.snapshot(failed(45), started(10))
        self.assertEqual(status(start + stop), "restarted")

    def test_restarting_daemon_with_no_timer_is_visible_between_failures(self):
        self.job.update(managed=False, timers=[], state="running")
        service = self.job["systemd"] = {"Restart": "always", "NRestarts": "2"}
        failures = failed(600) + failed(120) + failed(60)
        for substate in ("auto-restart", "auto-restart-queued", "running"):
            service["SubState"] = substate
            self.assertEqual(self.problems(failures, started(30)), ["recent_automatic_restarts"])
        self.assertEqual(self.problems(failed(600) + failed(360) + failed(301), started(300)), [])
        self.assertEqual(self.problems(failed(80) + failed(60)), [])
        self.assertEqual(self.problems(), [])
        for count in ("0", "1", "unknown", None):
            service["NRestarts"] = count
            self.assertEqual(self.problems(failures), [])
        service.update(NRestarts="53", Restart="no")
        self.assertEqual(self.problems(failures), [])

    def test_request_target_failures_and_unrecorded_submissions(self):
        self.assertEqual(self.problems(), [])  # last trigger can predate routing through JobMarshal
        self.assertEqual(self.problems(failed(599, unit=TARGET)), ["missing_submission"])
        self.assertEqual(self.problems(b"", started(598, TARGET)), ["missing_submission"])
        self.job["queue"] = {"state": "succeeded", "finished_at": NOW - 800}
        self.assertEqual(self.problems(), ["missing_submission"])
        self.timer["last"] = (NOW - 120) * 1_000_000
        self.assertEqual(self.problems(), [])

    def test_no_alarm_for_coalescing_pauses_or_terminal_run_spanning_trigger(self):
        for state in ("queued", "running", "starting", "uncertain", "retry_wait"):
            self.job["queue"] = {"state": state, "requested_at": NOW - 1000}
            self.assertEqual(self.problems(b"", started(598, TARGET)), [])
        self.job["queue"] = {"paused": True, "state": "idle"}
        self.assertEqual(self.problems(b"", started(598, TARGET)), [])
        self.job["queue"] = {"state": "succeeded", "requested_at": NOW - 1000, "finished_at": NOW - 410}
        self.assertEqual(self.problems(b"", started(598, TARGET)), [])

    def test_completion_relative_schedule_with_no_system_timer(self):
        self.job.update(policy={"after_completion_seconds": 120}, timers=[])
        self.job["queue"] = {"state": "succeeded", "finished_at": NOW - 400}
        self.assertEqual(self.problems(), [])
        self.job["queue"]["finished_at"] = NOW - 500
        self.assertEqual(self.problems(), ["overdue_recurrence"])
        self.job["queue"]["paused"] = True
        self.assertEqual(self.problems(), [])

    def test_overdue_deadline_uses_microseconds_and_grace(self):
        self.timer["next"] = (NOW - 400) * 1_000_000
        self.assertEqual(self.problems(), ["overdue_trigger"])
        for value in (0, None, 2**64 - 1, (NOW - 100) * 1_000_000):
            self.timer["next"] = value
            self.assertEqual(self.problems(), [])

    def test_failed_unmanaged_timer_needs_repeat_evidence_and_live_failure(self):
        self.job.update(managed=False, state="failed", systemd={"Result": "timeout"})
        self.timer["target"] = UNIT
        self.assertEqual(self.problems(failed(100)), [])
        self.assertEqual(self.problems(failed(100) + failed(200)), ["repeated_service_failure"])
        self.job["state"] = "scheduled"
        self.assertEqual(self.problems(failed(100) + failed(200), started(50)), [])

    def test_busy_unrelated_services_cannot_crowd_out_managed_timer_activations(self):
        def read(argv, **kwargs):
            if "--lines=1" in argv:
                records = started(90000)
            elif "MESSAGE_ID=" + telemetry.UNIT_FAILED in argv:
                records = b""
            elif "UNIT=" + TARGET in argv:
                self.assertIn("UNIT=" + UNIT, argv)
                self.assertNotIn("UNIT=busy.service", argv)
                records = started(600, TARGET)
            else:
                records = started(1, "busy.service") * (telemetry.LIMITS[telemetry.UNIT_STARTED] + 1)
            return subprocess.CompletedProcess(argv, 0, stdout=records)

        with patch("subprocess.run", side_effect=read):
            report = telemetry.collect([self.job, {"unit": "busy.service"}], NOW)
        self.assertEqual(report["activity"][TARGET]["activations"], 1)
        self.assertEqual(report["journal"]["coverage"], "partial")
        self.assertEqual(report["journal"]["truncated"], ["activations"])

    def test_post_start_work_is_included_in_recurrence_deadline(self):
        self.job.update(policy={"after_completion_seconds": 120, "use_exit_clock": True}, timers=[])
        self.job["queue"] = {"state": "succeeded", "finished_at": NOW - 10,
                             "last_run": {"completed_at": NOW - 900, "unit_completed_at": NOW - 20}}
        self.assertEqual(self.problems(), [])
        del self.job["queue"]["last_run"]["unit_completed_at"]
        self.assertEqual(self.problems(), ["overdue_recurrence"])
