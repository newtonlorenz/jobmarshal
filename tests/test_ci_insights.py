import json
import unittest
from unittest.mock import patch

from jobmarshal import ci_report
from jobmarshal.ci_insights import analyse
from jobmarshal.coordination import advise_ci


def workflow(number, branch, conclusion, attempt=1):
    return {"databaseId": number, "headBranch": branch, "headSha": str(number), "event": "pull_request",
            "workflowName": "tests", "conclusion": conclusion, "status": "completed", "attempt": attempt}


def report(repository, runs):
    jobs = []
    for run in runs:
        n = run["databaseId"]
        for attempt in range(1, run["attempt"] + 1):
            jobs.append(dict(id=10 * n + attempt, name="suite", runner_name="linux", run_id=n,
                             run_attempt=attempt, workflow_name="tests", head_sha=run["headSha"],
                             conclusion=run["conclusion"] if attempt == run["attempt"] else "failure",
                             created_at="2026-01-01T10:00:00Z", started_at="2026-01-01T10:02:00Z",
                             completed_at="2026-01-01T10:02:04Z"))

    def page(args, **kwargs):
        rows = [j for j in jobs if j["run_id"] == int(args[-1].split("/")[-2])]
        return json.dumps({"jobs": rows, "total_count": len(rows)})

    with patch("subprocess.check_output", side_effect=page), patch.object(
            ci_report, "read_log", return_value=b"FAILED a.py::test_size[private] - ValueError: private 12"):
        return {"repository": repository, "runs": runs, "advice": advise_ci(runs),
                "runner_details": ci_report.inspect(repository, runs, failure_logs=5)}


class Insights(unittest.TestCase):
    def test_scoped_run_ids_branch_hints_and_no_repeat_attempt_inflation(self):
        runs = [workflow(1, "topic", "cancelled"), workflow(2, "topic", "success", 2),
                workflow(3, "topic", "failure", 2), workflow(4, "main", "failure")]
        first = report("acme/a", runs)
        second = report("acme/b", [workflow(3, "topic", "failure")])
        group = first["runner_details"]["test_failures"][0]
        group["attempts"].extend([{"run_id": 1, "attempt": 1}, {"run_id": 2, "attempt": 1},
                                  {"run_id": 3, "attempt": 1}])
        first["runner_details"]["test_failures"].append(dict(group, job="another", raw_log="private"))
        result = analyse({"acme/a": first, "acme/b": second})
        self.assertNotIn("private", json.dumps(result))
        self.assertEqual(result["totals"]["runs"], 5)
        self.assertEqual(result["totals"]["failed"], 3)
        self.assertEqual(result["totals"]["cancelled"], 1)
        self.assertEqual(result["totals"]["possible_supersessions"], 1)
        self.assertEqual(result["totals"]["earlier_failed_attempts"], 2)
        repeated, = result["recurring_failures"]
        self.assertEqual(repeated["runs"], 3)
        self.assertEqual(repeated["repositories"], ["acme/a", "acme/b"])
        self.assertEqual(repeated["branches"], 3)
        self.assertEqual(repeated["test"], "a.py::test_size")
        self.assertEqual([r["dominant_stage"] for r in result["runners"]], ["queue", "unknown"])
        self.assertEqual(result["runners"][0]["queue_p95_seconds"], 120)

    def test_distinct_fingerprints_and_missing_logs_are_not_confirmed_repeats(self):
        a = report("acme/a", [workflow(1, "a", "failure")])
        b = report("acme/b", [workflow(1, "b", "failure")])
        b["runner_details"]["test_failures"][0]["fingerprint"] = "0" * 16
        b["runner_details"].update(partial_runs=1, failure_logs=dict(
            sampled=1, eligible=2, unavailable=1, truncated=1, unrecognised=0))
        result = analyse({"acme/a": a, "acme/b": b, "acme/c": {"runs": []}})
        self.assertEqual(result["recurring_failures"], [])
        self.assertEqual(result["repositories"][1]["failure_logs"]["unavailable"], 1)
        self.assertEqual(result["repositories"][1]["partial_runs"], 1)
        self.assertIsNone(result["repositories"][2]["failure_logs"])
        self.assertIsNone(result["repositories"][2]["sampled_runs"])

    def test_execution_is_separate_from_wait_and_does_not_pool_runner_percentiles(self):
        a = report("acme/a", [workflow(i, "main", "success") for i in range(1, 6)])
        a["runner_details"]["runners"][0]["execution"]["p95_seconds"] = 145
        result = analyse({"acme/a": a})
        self.assertEqual(result["runners"][0]["dominant_stage"], "execution")

    def test_profile_variation_efficiency_and_failure_counts(self):
        history = [dict(id="build", runner="r", seconds=sec, memory_mib=1024, cpu_seconds=sec * 1.5,
                        status="passed") for sec in (10, 10, 10, 11, 80)]
        history += [dict(id="build", runner="r", seconds=500, status="failed"),
                    dict(id="lint", runner="r", seconds=0, status="passed", memory_mib=None)]
        result = analyse({}, history)
        build, lint = result["tasks"]
        self.assertEqual(build["p95_seconds"], 80)
        self.assertEqual(build["failed"], 1)
        self.assertEqual(build["mean_cpu_cores"], 1.5)
        self.assertEqual(set(build["flags"]), {"variable", "slow", "memory_heavy"})
        self.assertIsNone(lint["mean_cpu_cores"])
        self.assertIsNone(lint["peak_memory_mib"])
        self.assertEqual(lint["flags"], [])

    def test_bounded_output_preserves_totals_and_rejects_bad_evidence(self):
        rows = [dict(id=f"task{i}", seconds=i, runner="r", status="passed") for i in range(150)]
        result = analyse({}, rows)
        self.assertEqual(result["totals"]["task_attempts"], 150)
        self.assertEqual(len(result["tasks"]) + result["omitted"]["tasks"], 150)
        self.assertGreater(result["omitted"]["tasks"], 0)
        self.assertEqual(result["tasks"][0]["id"], "task149")
        for bad in (float("nan"), -1, True):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                analyse({}, [dict(rows[0], seconds=bad)])
        with self.assertRaises(ValueError):
            analyse({"acme/a": {"repository": "acme/b", "runs": []}})

    def test_partial_reports_and_overflow_do_not_invent_complete_measurements(self):
        result = analyse({"acme/a": {"runs": []}})
        self.assertIsNone(result["totals"]["earlier_failed_attempts"])
        with self.assertRaises(ValueError):
            analyse({"acme/a": {"runs": []}, "ACME/A": {"runs": []}})
        with self.assertRaises(ValueError):
            analyse({}, [dict(id="compile", runner="r", seconds=5e-324, cpu_seconds=1, status="passed")])
