import argparse
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest

from unittest.mock import patch

from jobmarshal import calendar_slots, queue, slots


UNIT = "export.service"


def event(sequence, state, requested, at, attempt=0, **extra):
    return dict(unit=UNIT, sequence=sequence, state=state, requested_at=requested,
                attempt=attempt, at=at, **extra)


def receipt(slot, status, **extra):
    return dict(unit=UNIT, slot=slot, status=status, **extra)


class Calendar(unittest.TestCase):
    def test_timezone_and_window_boundaries(self):
        output = """Normalized form: *-*-* *:00:00
Next elapse: Sun 2023-12-31 19:00:00 EST
(in UTC): Mon 2024-01-01 00:00:00 UTC
Iteration #2: Sun 2023-12-31 20:00:00 EST
(in UTC): Mon 2024-01-01 01:00:00 UTC"""
        with patch("subprocess.run") as run:
            run.return_value.stdout = output
            self.assertEqual(calendar_slots.expand(["hourly", "hourly"], 1704067200, 1704070800), [1704067200])
            self.assertIn("--base-time=@1704067199", run.call_args.args[0])

    def test_exhaustion_and_unknown_forms(self):
        self.assertEqual(calendar_slots.parse("Normalized form: once\nNext elapse: never"), [])
        for output in ("", "Next elapse: never", "Normalized form: *:*:00.500000\nNext elapse: never",
                       "Normalized form: daily\nIteration #2: Mon 2024-01-01 00:00:00 UTC",
                       "Normalized form: daily\nNext elapse: Mon 2024-01-01 00:00:00 EST"):
            with self.assertRaises(ValueError):
                calendar_slots.parse(output)

    def test_loaded_calendar_only(self):
        raw = "LoadState=loaded\nTimersCalendar={ OnCalendar=Mon *-*-* 06:00:00 UTC ; next_elapse=n/a }"
        with patch("jobmarshal.systemd.systemctl", return_value=raw) as show:
            self.assertEqual(calendar_slots.rules("export.timer"), ["Mon *-*-* 06:00:00 UTC"])
            for invalid in (raw + "\nTimersMonotonic={ OnBootSec=1s }", raw.replace("loaded", "error"),
                            raw + "\nTimersCalendar=unknown"):
                show.return_value = invalid
                with self.assertRaises(ValueError):
                    calendar_slots.rules("export.timer")


class Slots(unittest.TestCase):
    def test_main_exit_and_post_command_delays_are_separate(self):
        events = [event(1, "queued", 10, 10), event(2, "starting", 10, 12, 1),
                  event(3, "succeeded", 10, 50, 1, verification="verified", completed_at=14, unit_completed_at=45)]
        row = slots.reconcile(UNIT, [10], events, 60, exclusive=True)["slots"][0]
        self.assertEqual((row["exit_delay_seconds"], row["unit_delay_seconds"], row["observation_lag_seconds"]),
                         (4, 35, 5))
        for bad in (13, 51, None):
            events[-1]["unit_completed_at"] = bad
            row = slots.reconcile(UNIT, [10], events, 60, exclusive=True)["slots"][0]
            self.assertNotIn("unit_delay_seconds", row)
            self.assertEqual(row["observation_lag_seconds"], 36)

    def test_completed_attempts_do_not_inflate_scheduled_opportunities(self):
        decisions = [
            event(1, "queued", 10, 10), event(2, "starting", 10, 12, 1),
            event(3, "retry_wait", 10, 15, 1), event(4, "starting", 10, 24, 2),
            event(5, "succeeded", 10, 29, 2, verification="verified"),
            event(6, "succeeded", 10, 31, 2, verification="verified", paused=True),
            event(7, "queued", 44, 44), event(8, "starting", 44, 45, 1),
            event(9, "succeeded", 44, 49, 1, verification="exit_only"),
        ]
        proof = [receipt(10, "submitted", requested_at=10), receipt(20, "coalesced"),
                 receipt(40, "submitted", requested_at=44), receipt(50, "cancelled")]
        report = slots.reconcile(UNIT, [10, 20, 40, 50], decisions, 55, grace_seconds=3, submissions=proof)
        self.assertEqual(report["counts"], {"verified": 1, "coalesced": 1, "exit_only": 1, "cancelled": 1})
        self.assertEqual(report["verified_fraction"], 0.25)
        self.assertEqual((report["late"], report["retries"]), (1, 1))
        first = report["slots"][0]
        self.assertEqual((first["completion_delay_seconds"], first["first_wait_seconds"]), (19, 2))

    def test_silence_only_means_missing_with_independent_evidence_or_exclusivity(self):
        times = [10, 20, 30, 40]
        report = slots.reconcile(UNIT, times, [], 32, grace_seconds=3, submissions=[receipt(10, "missing")])
        self.assertEqual([x["status"] for x in report["slots"]], ["missing", "unknown", "pending", "future"])
        self.assertTrue(report["coverage_partial"])
        self.assertEqual(slots.reconcile(UNIT, times, [], 32, grace_seconds=3, exclusive=True)["counts"]["missing"], 2)
        self.assertEqual(slots.reconcile(UNIT, times, [], 32, grace_seconds=3, exclusive=True, gap=True)["counts"]["unknown"], 2)

    def test_ambiguity_and_missing_transitions_cannot_be_promoted(self):
        events = [event(1, "queued", 10, 10), event(4, "succeeded", 10, 12, 1, verification="verified"),
                  event(5, "queued", 20, 20), event(6, "failed", 20, 21, 1), event(7, "queued", 22, 22)]
        report = slots.reconcile(UNIT, [10, 20, 30], events, 80, exclusive=True)
        self.assertEqual(report["counts"], {"unknown": 3})
        self.assertTrue(report["coverage_partial"])

    def test_gap_before_window_and_unfinished_states(self):
        events = [event(50, "queued", 2, 2), event(51, "failed", 2, 3, 1),
                  event(52, "queued", 10, 10), event(53, "deferred", 10, 14, 1),
                  event(54, "queued", 20, 20), event(55, "uncertain", 20, 33, 1),
                  event(56, "queued", 40, 40, paused=True)]
        report = slots.reconcile(UNIT, [10, 20, 30, 40], events, 81, exclusive=True)
        self.assertFalse(report["coverage_partial"])
        self.assertEqual(report["counts"], {"deferred": 1, "uncertain": 1, "missing": 1, "paused": 1})

    def test_duplicate_slot_and_reused_or_mixed_receipts_are_rejected(self):
        with self.assertRaises(ValueError):
            slots.reconcile(UNIT, [10, 10], [], 70, exclusive=True)
        for proof in ([receipt(10, "submitted", requested_at=30), receipt(20, "submitted", requested_at=30)],
                      [dict(receipt(10, "cancelled"), unit="other.service")], [receipt(30, "missing")]):
            with self.assertRaises(ValueError):
                slots.reconcile(UNIT, [10, 20], [], 70, submissions=proof)

    def test_later_schedule_cannot_overwrite_historical_slot(self):
        decisions = [event(1, "queued", 10, 10), event(2, "starting", 10, 13, 1),
                     event(3, "succeeded", 10, 21, 1, verification="verified"),
                     event(4, "queued", 22, 22)]
        report = slots.reconcile(UNIT, [10], decisions, 35, exclusive=True, before=20)
        self.assertEqual(report["counts"], {"verified": 1})
        self.assertEqual(report["slots"][0]["completion_delay_seconds"], 11)
        proof = [receipt(10, "submitted", requested_at=10, cost_usd=0, memory_full_avg60=2)]
        row = slots.reconcile(UNIT, [10], decisions, 35, submissions=proof)["slots"][0]
        self.assertEqual((row["cost_usd"], row["memory_full_avg60"]), (0, 2))
        with self.assertRaises(ValueError):
            slots.reconcile(UNIT, [10], decisions, 35, submissions=[dict(proof[0], cost_usd=float("nan"))])

    def test_merged_triggers_are_durable_without_becoming_executions(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for stamp in (10, 21, 31):
                queue.request(directory, {UNIT: {}}, UNIT, stamp)
            events = queue.decisions(directory, UNIT)["events"]
            from jobmarshal import trail
            self.assertEqual(trail.search(directory, UNIT, classification="coalesced")["matched"], 2)
            self.assertEqual([e["at"] for e in events if e.get("coalesced")], [21, 31])
            events += [event(4, "starting", 10, 35, 1),
                       event(5, "succeeded", 10, 38, 1, verification="verified")]
            result = slots.reconcile(UNIT, [10, 20, 30, 40], events, 80, exclusive=True)
            self.assertEqual(result["counts"], {"verified": 1, "coalesced": 2, "missing": 1})
            self.assertEqual(result["slots"][1]["owner_requested_at"], 10)
            self.assertEqual(result["verified_fraction"], 0.25)
            subset = slots.reconcile(UNIT, [20], events, 80, exclusive=True, before=30)
            self.assertEqual(subset["counts"], {"coalesced": 1})

    def test_multiple_submissions_in_one_exclusive_slot_are_ambiguous(self):
        events = [event(1, "queued", 10, 10), event(2, "queued", 10, 11, coalesced=True),
                  event(3, "queued", 10, 20, coalesced=True), event(4, "queued", 10, 20, coalesced=True)]
        result = slots.reconcile(UNIT, [10, 20], events, 80, exclusive=True)
        self.assertEqual(result["counts"], {"unknown": 2})
        self.assertTrue(result["coverage_partial"])

    def test_unproven_start_does_not_count_as_verified(self):
        events = [event(1, "queued", 10, 10), event(2, "succeeded", 10, 12, 1, verification="verified")]
        result = slots.reconcile(UNIT, [10], events, 75, exclusive=True)
        self.assertEqual(result["counts"], {"unknown": 1})
        self.assertTrue(result["coverage_partial"])

    def test_cli_reads_beyond_the_live_tail_and_makes_no_submission(self):
        parser = argparse.ArgumentParser()
        slots.register(parser.add_subparsers())
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            expected = directory / "expected.json"
            expected.write_text("[100]")
            queue.request(directory, {UNIT: {}}, UNIT, 100)
            for i in range(40):
                queue.set_paused(directory, {UNIT: {}}, UNIT, i % 2 == 0, 101 + i)
            before = queue.feedback(directory)
            args = parser.parse_args(["slots", UNIT, "--exclusive", "--expected", str(expected)])
            args.state_dir = directory
            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(args.coordination_handler(args), 0)
            report = json.loads(output.getvalue())
            self.assertEqual(report["counts"], {"outstanding": 1})
            self.assertEqual(queue.feedback(directory), before)
