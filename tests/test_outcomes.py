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
        unit = {"ExecMainCode": code, "ExecMainStatus": str(status)}
        self.row["last_run"] = {"result": result, "exit_status": status, "duration_seconds": 15}
        outcomes.complete(self.row, self.job, unit, 120)
        return self.row["state"]

    def write(self, name, data=b"receipt", at=110):
        path = self.root / name
        path.write_bytes(data)
        os.utime(path, (at, at))
        return path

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
