"""Contract tests for verified outcomes and duplicate-safe recovery."""

import json
import os
import tempfile
import unittest
from pathlib import Path

from jobmarshal import outcomes


class Outcomes(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.job = {
            **outcomes.DEFAULTS, "retry_exit_codes": [81], "retry_delay_seconds": 30, "max_attempts": 3,
            "deferred_exit_codes": [75],
        }
        self.row = {"attempts": 1}

    def start(self, receipt=None):
        self.job["receipt"] = receipt
        outcomes.validate(self.job)
        outcomes.prepare(self.row, self.job, 100)
        # Simulate the durable intent crossing the process boundary.
        self.row = json.loads(json.dumps(self.row))

    def finish(self, result="success", status=0, code="1"):
        unit = {"ExecMainCode": code, "ExecMainStatus": str(status),
                "Id": "batch.service", "ExecMainStartTimestampMonotonic": "502"}
        self.row["last_run"] = {"result": result, "exit_status": status, "duration_seconds": 15}
        outcomes.complete(self.row, self.job, unit, 120)
        return self.row["state"]

    def write(self, name, data=b"receipt", at=110):
        path = self.root / name
        path.write_bytes(data)
        os.utime(path, (at, at))
        return path

    def contract(self, **fields):
        self.row["boot"] = "boot-a"
        self.start({"path": str(self.root / "output.json"), "contract": "jobmarshal/v1"})
        obj = {"schema": "jobmarshal/v1", "boot_id": "boot-a", "unit": "batch.service", "started_us": 502}
        if fields.get("status") != "retry":
            obj.update(status="complete", selected=5, committed=5, failed=0, input_cursor=99, committed_cursor=99)
        path = self.root / "output.json"
        # Separate writes in the same simulated second must still advance mtime.
        ns = path.stat().st_mtime_ns + 1 if path.exists() else 110 * 10**9
        path.write_text(json.dumps({**obj, **fields}))
        os.utime(path, ns=(ns, ns))

    def test_bound_receipt_checks_identity_counts_cursors_and_explicit_empty_work(self):
        for fields in ({"boot_id": "boot-b"}, {"unit": "another.service"}, {"started_us": 501},
                       {"started_us": 502.0}, {"schema": "other"}, {"committed": 4}, {"failed": True},
                       {"selected": 2**63, "committed": 2**63},
                       {"status": "partial"}, {"committed_cursor": 98}, {"input_cursor": -1},
                       {"selected": 0, "committed": 0}, {"status": "no_work", "reason": "empty"},
                       {"status": "no_work", "selected": 0, "committed": 0, "reason": "   "}):
            with self.subTest(fields=fields):
                self.contract(**fields)
                self.assertEqual(self.finish(), "uncertain")
                self.assertNotIn("retry_at", self.row)
        self.contract()
        self.assertEqual(self.finish(), "succeeded")
        self.assertEqual(self.row["last_run"]["work_status"], "complete")
        self.contract(status="no_work", selected=0, committed=0, reason="private no-change reason")
        self.assertEqual(self.finish(), "succeeded")
        self.assertEqual(self.row["last_run"]["work_status"], "no_work")
        from jobmarshal import queue
        queue.record("batch.service", self.row, 120)
        self.assertEqual(self.row["events"][-1]["committed"], 0)
        self.assertNotIn("private no-change reason", json.dumps(self.row))

    def test_retry_hint_requires_fresh_attempt_and_honours_provider_delay(self):
        self.contract(status="retry", no_effect=True, retry_after_seconds=345)
        self.assertEqual(self.finish("exit-code", 81), "retry_wait")
        self.assertEqual(self.row["retry_at"], 465)
        self.row = {"attempts": 2}
        self.contract(status="retry", no_effect=True, retry_after_seconds=1)
        self.assertEqual(self.finish("exit-code", 81), "retry_wait")
        self.assertEqual(self.row["retry_at"], 180)
        self.row["attempts"] = 3
        self.contract(status="retry", no_effect=True, retry_after_seconds=6000)
        self.assertEqual(self.finish("exit-code", 81), "failed")
        self.assertEqual(self.row["cooldown_until"], 6120)

    def test_no_retry_with_untrusted_or_contradictory_hint(self):
        for changes in ({"retry_after_seconds": 86401}, {"retry_after_seconds": False},
                        {"no_effect": False}, {"started_us": 501}, {"committed": 1}, {"status": "complete"}):
            self.contract(**{"status": "retry", "no_effect": True, "retry_after_seconds": 5, **changes})
            self.assertEqual(self.finish("exit-code", 81), "uncertain")
            self.assertNotIn("retry_at", self.row)

    def test_unsafe_effect_requires_proof_even_after_a_policy_change(self):
        self.job.update(replay_safe=False, retry_exit_codes=[], deferred_exit_codes=[], max_attempts=1)
        for override in ({"receipt": None}, {"max_attempts": 2}, {"deferred_exit_codes": [75]},
                         {"retry_exit_codes": [81]}, {"replay_safe": 1}):
            with self.assertRaises(ValueError):
                outcomes.validate({**self.job, "receipt": {"path": "/tmp/x", "contract": "jobmarshal/v1"}, **override})
        self.contract()
        self.assertEqual(self.finish("timeout", 1), "uncertain")
        self.contract()
        self.job.update(replay_safe=True, retry_exit_codes=[81], max_attempts=3)
        self.assertEqual(self.finish("exit-code", 81), "uncertain")
        self.assertNotIn("retry_at", self.row)

    def test_newest_glob_must_be_fresh_and_large_enough(self):
        spec = {"path": str(self.root / "archive-*.dump"), "min_bytes": 6}
        self.write("archive-old.dump", at=95)
        self.start(spec)
        self.write("archive-new.dump.partial")
        self.assertEqual(self.finish(), "uncertain")
        self.start(spec)
        self.write("archive-new.dump", b"x")
        self.assertEqual(self.finish(), "uncertain")
        self.assertNotIn("successful_durations", self.row)
        self.start(spec)
        self.write("archive-final.dump", at=115)
        self.assertEqual(self.finish(), "succeeded")
        self.assertEqual(self.row["successful_durations"], [15])
        self.assertEqual(outcomes.advice(self.row, 120)[0], "verified")

    def test_zero_exit_with_missing_unchanged_or_backdated_receipt_is_not_replayed(self):
        path = self.root / "last-check"
        spec = {"path": str(path)}
        self.start(spec)
        self.assertEqual(self.finish(), "uncertain")
        self.write("last-check", at=100)
        self.start(spec)
        self.assertEqual(self.finish(), "uncertain")
        for timestamp in (80, 140):
            self.start(spec)
            self.write("last-check", at=timestamp)
            self.assertEqual(self.finish(), "uncertain")
            self.assertEqual(outcomes.advice(self.row, 120)[0], "inspect_receipt")
            self.assertNotIn("retry_at", self.row)
            self.assertEqual(self.row["last_run"]["verification"], "unverified")

    def test_json_match_is_exact_bounded_and_keeps_unrelated_fields_private(self):
        spec = {"path": str(self.root / "done.json"), "json_equals": {"ok": True}}
        for value in (b'{"ok":1}', b'{"ok":false}', b'[]', b'bad json', b'{"ok":true}' + b' ' * 65536):
            self.start(spec)
            self.write("done.json", value)
            self.assertEqual(self.finish(), "uncertain")
        self.start(spec)
        self.write("done.json", b'{"ok":true,"other":"not-for-agents"}', at=115)
        self.assertEqual(self.finish(), "succeeded")
        self.assertNotIn("not-for-agents", json.dumps(self.row))

    def test_ignore_symlink_and_fifo_without_opening_them(self):
        spec = {"path": str(self.root / "*.json"), "json_equals": {"ok": True}}
        self.start(spec)
        target = self.write("other", b'{"ok":true}')
        (self.root / "link.json").symlink_to(target)
        os.mkfifo(self.root / "pipe.json")
        self.assertEqual(self.finish(), "uncertain")

    def test_changed_policy_cannot_downgrade_required_receipt(self):
        self.start({"path": str(self.root / "expected")})
        self.job["receipt"] = None
        self.assertEqual(self.finish(), "uncertain")
        self.start()
        self.job["receipt"] = {"path": str(self.write("added"))}
        self.assertEqual(self.finish(), "uncertain")

    def test_deferred_exit_is_terminal_without_being_a_failure_or_success(self):
        for result in ("success", "exit-code"):
            self.start({"path": str(self.root / "output")})
            self.assertEqual(self.finish(result, 75), "deferred")
            self.assertNotIn("retry_at", self.row)
            self.assertNotIn("consecutive_failures", self.row)
            self.assertNotIn("successful_durations", self.row)
            self.assertEqual(outcomes.advice(self.row, 121)[0], "deferred")

    def test_bounded_retries_and_failure_cooldown(self):
        self.job.update(failure_threshold=2, cooldown_seconds=600)
        for attempt in (1, 2):
            self.row["attempts"] = attempt
            self.start()
            self.assertEqual(self.finish("exit-code", 81), "retry_wait")
            self.assertEqual(self.row["retry_at"], 120 + 30 * attempt)
            self.assertNotIn("consecutive_failures", self.row)
        self.row["attempts"] = 3
        self.start()
        self.assertEqual(self.finish("exit-code", 81), "failed")
        self.assertNotIn("cooldown_until", self.row)
        self.start()
        self.assertEqual(self.finish("timeout", 81), "failed")
        self.assertEqual(self.row["cooldown_until"], 720)
        self.row["state"] = "queued"
        self.assertEqual(outcomes.advice(self.row, 719)[0], "wait")
        self.assertIsNone(outcomes.advice(self.row, 720))
        self.start()
        self.assertEqual(self.finish(), "succeeded")
        self.assertNotIn("cooldown_until", self.row)
        self.assertNotIn("consecutive_failures", self.row)

    def test_retry_delay_never_exceeds_one_day(self):
        self.job.update(max_attempts=10, retry_delay_seconds=86400)
        self.row["attempts"] = 9
        self.start()
        self.assertEqual(self.finish("exit-code", 81), "retry_wait")
        self.assertEqual(self.row["retry_at"], 120 + 86400)

    def test_signals_and_timeouts_are_never_mistaken_for_retryable_exits(self):
        for result, code in (("signal", "2"), ("oom-kill", "2"), ("timeout", "1")):
            self.start()
            self.assertEqual(self.finish(result, 81, code), "failed")
            self.assertNotIn("retry_at", self.row)
            self.assertEqual(outcomes.advice(self.row, 120)[0], "inspect_failure")
            self.assertEqual(self.row["last_run"]["classification"], result.replace("-", "_"))
        self.start()
        self.assertEqual(self.finish("timeout", 75), "failed")

    def test_reject_ambiguous_mappings_unsafe_globs_and_unbounded_policy(self):
        for patch in ({"deferred_exit_codes": [81]}, {"deferred_exit_codes": [False]},
                      {"cooldown_seconds": 0}, {"failure_threshold": -1},
                      {"receipt": {"path": "/tmp/**/last"}}, {"receipt": {"path": "relative"}},
                      {"receipt": {"path": "/tmp/../other"}}, {"receipt": {"path": "/tmp/*/receipt"}},
                      {"receipt": {"path": "/tmp/file", "min_bytes": True}},
                      {"receipt": {"path": "/tmp/file", "json_equals": {}}},
                      {"receipt": {"path": "/tmp/file", "json_equals": {"x": []}}}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                outcomes.validate({**self.job, **patch})


class DurableOutcomes(unittest.TestCase):
    def setUp(self):
        if __package__:
            from .test_queue import BACKUP, Host
        else:
            from test_queue import BACKUP, Host
        from jobmarshal import queue
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.unit, self.host = BACKUP, Host()
        self.config = queue.policy({"jobs": {BACKUP: {
            "receipt": {"path": str(self.root / "output")},
            "deferred_exit_codes": [75], "after_completion_seconds": 10,
            "failure_threshold": 2, "cooldown_seconds": 90,
        }}})
        queue.request(self.root, self.config["jobs"], BACKUP, 100)

    def tick(self, now):
        from jobmarshal import queue
        return queue.tick(self.root, self.config, now, self.host)[self.unit]

    def test_deferral_requeues_once_and_unknown_receipt_blocks_future_starts(self):
        from jobmarshal import queue
        self.tick(100)
        self.host.finish(self.unit, status=75)
        self.assertEqual(self.tick(101)["state"], "deferred")
        self.assertEqual(self.tick(110)["state"], "deferred")
        self.assertEqual(self.tick(111)["state"], "starting")
        self.host.finish(self.unit)
        self.assertEqual(self.tick(119)["state"], "uncertain")
        self.assertEqual(self.tick(200)["state"], "uncertain")
        self.assertEqual(self.host.starts, [self.unit, self.unit])
        self.assertEqual(queue.feedback(self.root)[-1]["verification"], "unverified")

    def test_unreconciled_effect_suppresses_calendar_and_relative_replay(self):
        from jobmarshal import queue
        self.config = queue.policy({"jobs": {self.unit: {
            "receipt": {"path": str(self.root / "receipt"), "contract": "jobmarshal/v1"},
            "replay_safe": False, "after_completion_seconds": 60,
        }}})
        self.tick(100)
        self.host.finish(self.unit, status=1, result="exit-code")
        self.assertEqual(self.tick(101)["state"], "uncertain")
        queue.request(self.root, self.config["jobs"], self.unit, 200)
        self.assertEqual(self.tick(201)["state"], "uncertain")
        self.assertEqual(self.host.starts, [self.unit])

    def test_cooldown_survives_pending_request_and_verified_run_clears_it(self):
        from jobmarshal import queue
        for now in (100, 111):
            self.tick(now)
            self.host.finish(self.unit, status=1, result="exit-code")
            self.assertEqual(self.tick(now + 1)["state"], "failed")
        self.assertEqual(self.tick(122)["state"], "queued")
        self.assertEqual(self.tick(201)["state"], "queued")
        self.assertEqual(len(self.host.starts), 2)
        self.assertEqual(self.tick(202)["state"], "starting")
        output = self.root / "output"
        output.write_bytes(b"finished")
        os.utime(output, (203, 203))
        self.host.finish(self.unit)
        result = self.tick(210)
        self.assertEqual(result["state"], "succeeded")
        self.assertNotIn("cooldown_until", result)
        self.assertEqual(queue.feedback(self.root)[-1]["verification"], "verified")

    def test_post_command_counts_against_occupancy_but_cannot_refresh_the_main_output(self):
        from jobmarshal import queue
        self.config["jobs"][self.unit]["use_exit_clock"] = True
        self.tick(100)
        self.host.finish(self.unit, duration=4)
        unit = self.host.data[self.unit]
        main_exit = self.host.monotonic_us()
        unit.update(ActiveState="activating", SubState="start-post")
        self.host.monotonic_us = lambda: main_exit + 2_000_000
        self.assertEqual(self.tick(106)["state"], "running")
        output = self.root / "output"
        output.write_bytes(b"finished")
        os.utime(output, (104, 104))
        unit.update(ActiveState="inactive", InactiveEnterTimestampMonotonic=str(main_exit + 60_000_000))
        self.host.monotonic_us = lambda: main_exit + 62_000_000
        result = self.tick(166)
        self.assertEqual(result["successful_durations"], [64])
        run = result["last_run"]
        self.assertEqual((run["main_duration_seconds"], run["duration_seconds"]), (4, 64))
        self.assertEqual((run["completed_at"], run["unit_completed_at"], run["finished_at"]), (104, 164, 166))
        self.assertEqual(queue.feedback(self.root)[-1]["unit_completed_at"], 164)
        self.host.monotonic_us = lambda: main_exit + 69_000_000
        self.assertEqual(self.tick(173)["state"], "succeeded")
        self.host.monotonic_us = lambda: main_exit + 70_000_000
        self.assertEqual(self.tick(174)["state"], "starting")

    def test_stale_or_unset_unit_timestamps_keep_the_main_duration(self):
        for now, stamp in [(100, "0"), (120, "1"), (140, "[not set]"), (160, "999999999")]:
            with self.subTest(stamp=stamp):
                self.tick(now)
                self.host.finish(self.unit, duration=2)
                self.host.data[self.unit]["InactiveEnterTimestampMonotonic"] = stamp
                output = self.root / "output"
                output.write_bytes(b"finished")
                os.utime(output, (now + 1, now + 1))
                run = self.tick(now + 2)["last_run"]
                self.assertEqual(run["duration_seconds"], 2)
                self.assertNotIn("unit_completed_at", run)

    def test_subsecond_result_keeps_order_and_cumulative_verified_work(self):
        from jobmarshal import queue
        spec = self.config["jobs"][self.unit]["receipt"]
        spec["contract"] = outcomes.CONTRACT
        for now, count in [(100, 2), (125, 0), (150, 3)]:
            self.tick(now)
            self.host.finish(self.unit, duration=0)
            unit = self.host.data[self.unit]
            unit.update(Id=self.unit)
            start = int(unit["ExecMainStartTimestampMonotonic"])
            unit["ExecMainExitTimestampMonotonic"] = str(start + 300_000)
            self.host.monotonic_us = lambda: start + 500_000
            output = self.root / "output"
            output.write_text(json.dumps(dict(schema=outcomes.CONTRACT, unit=self.unit, boot_id=self.host.boot(),
                started_us=start, status="complete" if count else "no_work", reason="empty",
                selected=count, committed=count, failed=0, input_cursor=7, committed_cursor=7)))
            os.utime(output, (now, now))
            result = self.tick(now)
            run = result["last_run"]
            self.assertEqual((run["started_at"], run["completed_at"]), (now, now))
            self.assertNotIn("unit_completed_at", run)
            self.assertEqual(result["recent_runs"][-1]["committed"], count)
        for counters in [result["totals"], result["daily"]["1970-01-01"]]:
            self.assertEqual((counters["complete"], counters["no_work"], counters["committed"]), (2, 1, 5))
        self.assertEqual(queue.feedback(self.root)[-1]["work_status"], "complete")

    def test_wait_samples_do_not_duplicate_time_and_failure_does_not_refresh_success(self):
        job = self.config["jobs"][self.unit]
        job.update(min_available_mib=512, max_memory_full_avg60=5)
        self.host.free, self.host.pressure = 256, 8
        self.tick(100)
        self.host.free = 1024
        self.tick(105)
        self.host.pressure = 1
        self.tick(115)
        self.host.finish(self.unit, duration=5)
        output = self.root / "output"
        output.write_bytes(b"finished")
        os.utime(output, (120, 120))
        result = self.tick(120)
        self.assertEqual(result["recent_runs"][-1]["wait_by_reason"],
                         {"available memory": 5, "memory pressure": 10})
        self.assertEqual(self.tick(130)["last_verified_at"], 120)
        self.host.finish(self.unit, status=1, result="exit-code", duration=5)
        result = self.tick(135)
        self.assertEqual(result["last_verified_at"], 120)
        self.assertNotIn("wait_by_reason", result["recent_runs"][-1])
