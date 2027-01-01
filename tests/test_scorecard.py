import argparse
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest

from jobmarshal import scorecard, slots

UNIT = "export.service"


def window(start, outcomes=("verified", "verified", "verified"), *, host="worker"):
    times = [start + i * 60 for i in range(len(outcomes))]
    events = []
    for i, (t, outcome) in enumerate(zip(times, outcomes)):
        if outcome == "missing":
            continue
        terminal = "succeeded" if outcome in {"verified", "exit_only", "no_work"} else outcome
        for state, attempt, at in (("queued", 0, t), ("starting", 1, t + i + 1), (terminal, 1, t + 10)):
            events.append({"at": at, "attempt": attempt, "state": state, "unit": UNIT, "requested_at": t,
                           "sequence": len(events) + 1, "verification": "verified" if outcome == "no_work" else outcome})
        events[-1]["completed_at"] = t + 7
        if outcome in {"verified", "no_work"}:
            events[-1].update(work_status="no_work" if outcome == "no_work" else "complete",
                              committed=0 if outcome == "no_work" else 10)
    report = slots.reconcile(UNIT, times, events, times[-1] + 60, exclusive=True)
    report["host"] = host
    for row in report["slots"]:
        row.update(cost_usd=0.1, memory_full_avg60=2)
        if row["status"] != "verified":
            row["committed"] = 0
    return report


class Scorecard(unittest.TestCase):
    def setUp(self):
        self.before = window(0, ("verified", "failed", "verified"))
        self.after = window(86400)

    def comparison(self):
        return scorecard.compare(self.before, self.after)["jobs"][0]

    def test_matched_closed_slots_and_nearest_rank_metrics(self):
        row = self.comparison()
        self.assertEqual(row["verdict"], "observed_gain")
        self.assertEqual(row["before"]["verified_per_slot"], 2 / 3)
        self.assertAlmostEqual(row["before"]["usd_per_verified"], 0.15)
        self.assertEqual(row["after"]["wait_p50_seconds"], 2)
        self.assertEqual(row["after"]["wait_p95_seconds"], 3)
        self.assertEqual(row["after"]["completion_p95_seconds"], 10)
        self.assertEqual(row["after"]["first_attempt_verified"], 3)
        self.assertEqual(scorecard.percentile(range(1, 21), 95), 19)
        self.assertIsNone(scorecard.percentile([], 95))

    def test_service_exit_is_separate_from_dispatcher_observation(self):
        self.assertEqual(self.after["slots"][0]["observation_lag_seconds"], 3)
        self.assertEqual(self.comparison()["after"]["exit_mean_seconds"], 7)
        self.after["slots"][0]["exit_delay_seconds"] = 9
        self.assertIn("exit_p95_seconds", self.comparison()["regressions"])
        del self.after["slots"][0]["exit_delay_seconds"]
        self.assertEqual(self.comparison()["verdict"], "incomplete")
        self.after["slots"][0]["exit_delay_seconds"] = 11
        with self.assertRaises(ValueError):
            self.comparison()

    def test_post_start_delay_can_regress_with_unchanged_main_exit_and_observation(self):
        for report in (self.before, self.after):
            for slot in report["slots"]:
                slot["unit_delay_seconds"] = 8
        self.after["slots"][0]["unit_delay_seconds"] = 10
        result = self.comparison()
        self.assertEqual(result["verdict"], "regression")
        self.assertEqual(result["regressions"], ["unit_mean_seconds", "unit_p95_seconds"])
        self.assertEqual(result["after"]["unit_samples"], 3)
        self.assertAlmostEqual(result["after"]["unit_mean_seconds"], 26 / 3)
        for delay in (6, 11, True, float("nan")):
            with self.subTest(delay=delay), self.assertRaises(ValueError):
                self.after["slots"][0]["unit_delay_seconds"] = delay
                self.comparison()

    def test_optional_unit_timing_preserves_old_reports_but_flags_partial_comparisons(self):
        result = self.comparison()
        self.assertEqual(result["verdict"], "observed_gain")
        self.assertIsNone(result["before"]["unit_mean_seconds"])
        self.assertEqual(result["before"]["unit_samples"], 0)
        self.after["slots"][0]["unit_delay_seconds"] = None
        self.assertEqual(self.comparison()["verdict"], "incomplete")
        for slot in self.after["slots"]:
            slot["unit_delay_seconds"] = 9
        result = self.comparison()
        self.assertIn("incomplete_unit_delay", result["before"]["gaps"])
        self.assertEqual(result["verdict"], "incomplete")
        for slot in self.before["slots"]:
            slot["unit_delay_seconds"] = 9
        del self.after["slots"][1]["unit_delay_seconds"]
        self.assertEqual(self.comparison()["verdict"], "incomplete")

    def test_empty_success_is_visible_but_cannot_create_a_gain(self):
        self.after = window(86400, ("verified", "no_work", "verified"))
        row = self.comparison()
        self.assertEqual(row["verdict"], "unchanged")
        self.assertEqual(row["after"]["verified_per_slot"], 1)
        self.assertEqual(row["after"]["productive_verified"], 2)
        self.assertEqual(row["after"]["verified_no_work"], 1)
        self.assertEqual(row["after"]["committed"], 20)
        self.assertAlmostEqual(row["after"]["usd_per_committed"], 0.015)
        self.after["slots"][0].update(work_status="no_work", committed=0)
        self.assertEqual(self.comparison()["verdict"], "regression")
        self.assertIn("committed", self.comparison()["regressions"])

    def test_smaller_batches_cannot_manufacture_gains(self):
        for slot in self.after["slots"]:
            slot.update(work_status="complete", committed=1)
        self.assertIn("committed", self.comparison()["regressions"])
        self.assertEqual(self.comparison()["verdict"], "regression")

    def test_non_integer_counts_and_contradictory_receipts_are_rejected(self):
        for amount in (-1, 0.5, True, 0):
            self.after["slots"][0].update(committed=amount, work_status="complete")
            with self.assertRaises(ValueError):
                self.comparison()
        self.after["slots"][0].update(work_status="no_work", committed=1)
        with self.assertRaises(ValueError):
            self.comparison()

    def test_average_delay_increase_hidden_by_percentiles_blocks_gain(self):
        self.after["slots"][0]["first_wait_seconds"] = 2
        row = self.comparison()
        self.assertEqual(row["verdict"], "regression")
        self.assertEqual(row["regressions"], ["wait_mean_seconds"])
        self.assertAlmostEqual(row["after"]["wait_mean_seconds"], 7 / 3)
        self.after["slots"][0]["first_wait_seconds"] = 1
        self.before["slots"][0]["completion_delay_seconds"] = 8
        row = self.comparison()
        self.assertEqual(row["verdict"], "regression")
        self.assertEqual(row["regressions"], ["completion_mean_seconds"])

    def test_observed_gain_never_overrides_regression(self):
        self.after["slots"][0].update(first_wait_seconds=5, completion_delay_seconds=15,
                                      attempts=2, cost_usd=0.2, memory_full_avg60=8)
        row = self.comparison()
        self.assertEqual(row["verdict"], "regression")
        self.assertTrue({"wait_p95_seconds", "completion_p95_seconds", "retries", "cost_usd",
                         "max_memory_full_avg60"} <= set(row["regressions"]))

    def test_dropped_triggers_stay_in_denominator(self):
        self.after = window(86400, ("missing", "verified", "missing"))
        row = self.comparison()
        self.assertEqual(row["after"]["verified_per_slot"], 1 / 3)
        self.assertEqual(row["after"]["requests"], 1)
        self.assertIn("missing", row["regressions"])
        self.assertIn("verified_per_slot", row["regressions"])

    def test_missing_cost_pressure_or_delivery_records_suppress_gains(self):
        for field in ("cost_usd", "memory_full_avg60", "first_wait_seconds", "completion_delay_seconds", "committed"):
            self.after = window(86400)
            self.after["slots"][0].pop(field)
            self.assertEqual(self.comparison()["verdict"], "incomplete", field)
        self.after = window(86400)
        self.after["coverage_partial"] = True
        self.assertEqual(self.comparison()["verdict"], "incomplete")
        for status in ("exit_only", "unknown", "uncertain", "paused", "pending", "outstanding", "future"):
            self.after = window(86400)
            self.after["slots"][0]["status"] = status
            self.assertEqual(self.comparison()["verdict"], "incomplete", status)

    def test_known_zero_baseline_and_inconsistent_timing(self):
        self.before = window(0, ("missing",) * 3)
        self.assertEqual(self.comparison()["verdict"], "incomplete")
        self.after["slots"][0]["first_wait_seconds"] = 20
        with self.assertRaises(ValueError):
            self.comparison()

    def test_schedule_and_workload_must_match(self):
        for variant in (window(60), window(86400, ("verified",)), dict(self.after, grace_seconds=90),
                        dict(self.after, workload="small")):
            self.after = variant
            self.assertEqual(self.comparison()["verdict"], "unmatched")

    def test_malformed_reports_do_not_produce_results(self):
        with self.assertRaises(ValueError):
            scorecard.compare([self.before, self.before], self.after)
        for value in (float("nan"), -1, True, float("inf")):
            self.after["slots"][0]["cost_usd"] = value
            with self.assertRaises(ValueError):
                self.comparison()

    def test_cli_keeps_unpaired_jobs_visible(self):
        parser = argparse.ArgumentParser()
        scorecard.register(parser.add_subparsers())
        with tempfile.TemporaryDirectory() as work:
            a, b = Path(work) / "old.json", Path(work) / "new.json"
            a.write_text(json.dumps([self.before, window(0, host="other")]))
            b.write_text(json.dumps(self.after))
            args = parser.parse_args(["scorecard", str(a), str(b)])
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(args.coordination_handler(args), 0)
            rows = json.loads(output.getvalue())["jobs"]
            self.assertEqual([(r["host"], r["verdict"]) for r in rows],
                             [("other", "incomplete"), ("worker", "observed_gain")])
