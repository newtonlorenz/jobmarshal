import argparse
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from jobmarshal import queue
from jobmarshal.coordination import advise_ci, register, route, worker_capacity


UNIT = "render.service"


def snapshot(memory, load=1, legacy=False):
    name = "jobharbour" if legacy else "jobmarshal"
    return {
        "resources": {"available_mib": memory, "load1": load, "cpu_count": 2, "memory_full_avg60": 1},
        "checked_at": 1000,
        "jobs": [
            {
                "unit": UNIT, "managed": True, "state": "idle", "queue": {}, "timers": [],
                "shadow": {"decision": "eligible"},
                "policy": queue.policy({"jobs": {UNIT: {"min_available_mib": 512}}})["jobs"][UNIT],
                "systemd": {"ActiveState": "inactive", "LoadState": "loaded", "Type": "oneshot",
                            "RemainAfterExit": "no", "Restart": "no"},
            },
            {
                "unit": name + ".service", "managed": False, "state": "scheduled", "systemd": {},
                "timers": [{"unit": name + ".timer", "active": "active", "target": name + ".service"}],
            },
        ],
    }


class Placement(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.ledger = Path(directory.name) / "routes"
        self.hosts = {"west": snapshot(4096, 8), "east": snapshot(3072, 1)}
        self.submissions = []

    def transport(self, host, command, *args, legacy=False):
        if command == "inventory":
            return self.hosts[host]
        self.assertEqual((command, args), ("request", (UNIT,)))
        self.submissions.append(host)
        return {"state": "queued", "requested_at": 1100}

    def submit(self, transport=None):
        return route(UNIT, self.hosts, submit=True, request_id="render-1", ledger=self.ledger,
                     transport=transport or self.transport)

    def test_preview_scores_memory_load_and_running_jobs_without_writing(self):
        def preview():
            return route(UNIT, self.hosts, ledger=self.ledger, transport=self.transport)["host"]

        self.assertEqual(preview(), "east")
        self.hosts["west"]["resources"]["load1"] = 1
        self.assertEqual(preview(), "west")
        self.hosts["west"]["jobs"].append({"unit": "resize.service", "state": "running", "managed": True})
        self.assertEqual(preview(), "east")
        self.assertFalse(self.ledger.exists())
        self.assertFalse(self.submissions)

    def test_only_eligible_managed_services_on_enabled_dispatchers(self):
        self.hosts["west"]["jobs"][0]["managed"] = False
        for changes in ({"queue": {"paused": True}}, {"shadow": {"decision": "hold", "reasons": ["cooldown"]}},
                        {"timers": [{"unit": "render.timer", "target": UNIT, "active": "active"}]},
                        {"shadow": None}):
            self.hosts["east"] = snapshot(3072)
            self.hosts["east"]["jobs"][0].update(changes)
            self.assertEqual(self.submit()["status"], "held")
        self.hosts["east"] = snapshot(3072)
        self.hosts["east"]["jobs"][1]["timers"].clear()
        self.assertEqual(self.submit()["status"], "held")
        self.assertFalse(self.submissions)

    def test_busy_or_unreachable_replica_does_not_trigger_blind_failover(self):
        for state in ("queued", "retry_wait", "starting", "running", "uncertain"):
            self.hosts["west"]["jobs"][0]["queue"] = {"state": state}
            self.assertEqual(self.submit()["status"], "held")
        self.hosts["west"] = {}
        self.assertEqual(self.submit()["status"], "held")
        self.assertFalse(self.submissions)

    def test_concurrent_submissions_dispatch_once_and_do_not_reassign_identity(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.submit(), range(4)))
        self.assertEqual(self.submissions, ["east"])
        self.assertEqual(sum(r.get("replayed", False) for r in results), 3)
        self.assertTrue(all(r["host"] == "east" and r["status"] == "queued" for r in results))
        with self.assertRaises(ValueError):
            route("different.service", self.hosts, submit=True, request_id="render-1",
                  ledger=self.ledger, transport=self.transport)

    def test_lost_ack_or_interrupted_process_preserves_single_intent(self):
        def interrupted(host, command, *args, legacy):
            reply = self.transport(host, command, *args)
            if command == "request":
                raise KeyboardInterrupt
            return reply

        with self.assertRaises(KeyboardInterrupt):
            self.submit(interrupted)
        self.hosts.pop("east")
        result = self.submit()
        self.assertEqual((result["status"], result["host"]), ("uncertain", "east"))
        self.assertEqual(self.submissions, ["east"])

    def test_legacy_rechecks_capacity_and_blocking_units(self):
        self.hosts = {"old": snapshot(256, legacy=True)}
        del self.hosts["old"]["jobs"][0]["shadow"]
        self.assertIsNone(route(UNIT, self.hosts, legacy=True, transport=self.transport)["host"])
        self.hosts["old"]["resources"]["available_mib"] = 2048
        self.assertEqual(route(UNIT, self.hosts, legacy=True, transport=self.transport)["host"], "old")
        self.hosts["old"]["jobs"][0]["policy"]["block_units"] = ["missing.service"]
        self.assertIsNone(route(UNIT, self.hosts, legacy=True, transport=self.transport)["host"])

    def test_unacknowledged_submission_cannot_fall_back_to_another_host(self):
        def disconnected(host, command, *args, legacy):
            reply = self.transport(host, command, *args)
            if command == "request":
                raise TimeoutError
            return reply

        self.assertEqual(self.submit(disconnected)["status"], "uncertain")
        self.assertEqual(self.submit()["status"], "uncertain")
        self.assertEqual(self.submissions, ["east"])

    def test_unmanaged_in_flight_or_recurring_jobs_are_not_portable(self):
        self.hosts["east"]["jobs"][0]["policy"]["after_completion_seconds"] = 60
        self.hosts["west"]["jobs"][0]["managed"] = False
        self.assertEqual(self.submit()["status"], "held")
        self.hosts["east"] = snapshot(3072)
        self.hosts["west"]["jobs"][0]["systemd"]["ActiveState"] = "activating"
        self.assertEqual(self.submit()["status"], "held")
        self.assertFalse(self.submissions)

    def test_cli_rejects_missing_identity_with_a_concise_message(self):
        result = subprocess.run([sys.executable, "-m", "jobmarshal", "route", UNIT, "--host", "west", "--submit"],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--request-id", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_submit_fails_before_network_without_explicit_allowlist_identity_and_ledger(self):
        for hosts, options in (([], {}), (["-oProxyCommand=bash"], {}), (["west"], {"ledger": self.ledger}),
                               (["west"], {"request_id": "id"})):
            with self.assertRaises(ValueError):
                route(UNIT, hosts, submit=True, transport=self.transport, **options)
        self.assertFalse(self.submissions)


class Capacity(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.proc = self.root / "proc"
        (self.proc / "self").mkdir(parents=True)
        (self.proc / "meminfo").write_text("MemAvailable: 8192000 kB\n")
        (self.proc / "self/cgroup").write_text("0::/runner/step\n")
        (self.root / "cgroup.controllers").write_text("cpu memory")
        self.step = self.root / "runner/step"
        self.step.mkdir(parents=True)

    def capacity(self):
        return worker_capacity(6, 512, 512, proc=self.proc, cgroup=self.root, affinity=8)

    def test_tightest_ancestor_cpu_and_memory_limits_apply(self):
        self.assertEqual(self.capacity()["workers"], 6)
        (self.step / "cpu.max").write_text("max 100000")
        (self.root / "cpu.max").write_text("350000 100000")
        self.assertEqual(self.capacity()["workers"], 3)
        (self.step.parent / "memory.max").write_text(str(2048 * 1024**2))
        (self.step.parent / "memory.current").write_text(str(512 * 1024**2))
        self.assertEqual(self.capacity()["workers"], 2)
        (self.step.parent / "memory.high").write_text(str(1200 * 1024**2))
        self.assertEqual(self.capacity()["workers"], 0)

    def test_unknown_memory_holds_and_cli_has_explicit_limits(self):
        (self.proc / "meminfo").write_text("")
        self.assertEqual(self.capacity()["workers"], 0)
        parser = argparse.ArgumentParser()
        register(parser.add_subparsers(dest="command"))
        args = parser.parse_args(["ci-workers", "--max-workers", "3", "--worker-mib", "512"])
        self.assertTrue(callable(args.coordination_handler))
        self.assertFalse(parser.parse_args(["route", UNIT, "--host", "west"]).submit)


class WorkflowAdvice(unittest.TestCase):
    def test_run_without_jobs_is_distinct_from_failed_lookup_and_unassigned_job(self):
        from unittest.mock import patch
        from jobmarshal.ci_report import inspect

        def response(command, **kwargs):
            if "/runs/1/" in command[-1]:
                return b'{"total_count":0,"jobs":[]}'
            if "/runs/2/" in command[-1]:
                return b'{"total_count":1,"jobs":[{"conclusion":"cancelled"}]}'
            raise OSError("unavailable")

        runs = [{"databaseId": i, "status": "completed", "conclusion": "cancelled"}
                for i in (1, 2, 3)]
        with patch("subprocess.check_output", side_effect=response):
            report = inspect("example/repo", runs)
        self.assertEqual(report["runs_without_jobs"], [
            {"run_id": 1, "status": "completed", "conclusion": "cancelled"}])
        self.assertEqual(report["partial_runs"], 1)
        self.assertEqual(report["runners"][0]["jobs"], 1)
        self.assertEqual(report["runners"][0]["runner"], "unassigned")

    def test_runner_timings_are_separate_from_failures_and_cancellations(self):
        from jobmarshal.ci_report import summarise
        job = {"runner_name": "east", "name": "tests", "conclusion": "failure",
               "created_at": "2026-01-01T00:00:00Z", "started_at": "2026-01-01T00:00:04Z",
               "completed_at": "2026-01-01T00:01:04Z", "steps": [{"name": "unit", "conclusion": "failure"}]}
        report = summarise([{**job, "run_id": i} for i in (1, 2)] + [{"conclusion": "cancelled"}])
        group, unknown = report["runners"]
        self.assertEqual(group["wait"]["p95_seconds"], 4)
        self.assertEqual(group["execution"]["p95_seconds"], 60)
        self.assertEqual(unknown["wait"]["samples"], 0)
        self.assertEqual(report["repeated_steps"][0]["runs"], [1, 2])

    def test_runner_use_wasted_work_and_unstable_jobs_lead_to_specific_advice(self):
        from jobmarshal.ci_report import summarise

        def job(run, created, start, end, conclusion="success", sha="a", runner="east"):
            clock = [f"2026-01-01T{m // 60:02}:{m % 60:02}:00Z" for m in (created, start, end)]
            return {"run_id": run, "name": "tests", "head_sha": sha, "runner_name": runner, "conclusion": conclusion,
                    "created_at": clock[0], "started_at": clock[1], "completed_at": clock[2],
                    "steps": [{"name": "unit", "conclusion": conclusion}]}

        busy = [job(1, 0, 0, 20, "failure"), job(2, 0, 20, 40), job(3, 10, 30, 50, "cancelled", "b"),
                job(4, 10, 50, 60, "failure", "c")]
        idle = [job(5, 0, 0, 1, sha="d", runner="west"), job(6, 0, 59, 60, sha="e", runner="west")]
        report = summarise(busy + idle)
        east, west = report["runners"]
        self.assertEqual((east["busy_seconds"], east["utilisation"], east["discarded_seconds"]), (3600, 1.0, 1200))
        self.assertEqual(west["utilisation"], round(2 / 60, 3))
        self.assertEqual(report["unstable_jobs"], [{"workflow": "", "job": "tests", "commits": 1}])
        other = summarise([{**row, "workflow_name": f"flow {row['run_id']}"} for row in busy])
        self.assertEqual((other["unstable_jobs"], other["repeated_steps"]), ([], []))
        self.assertEqual([(a["kind"], a.get("runner")) for a in report["advice"]], [
            ("runner_saturated", "east"), ("discarded_work", "east"), ("runner_idle_while_waiting", "west"),
            ("unstable_job", None), ("recurring_failure", None)])

    def test_same_branch_does_not_supersede_main_or_another_workflow(self):
        def run(number, **kwargs):
            return {"databaseId": number, "headBranch": "feature", "headSha": str(number), "workflowDatabaseId": 4,
                    "event": "pull_request", "status": "queued", **kwargs}

        data = [run(1), run(2, workflowDatabaseId=3), run(3, event="push"),
                run(4, status="completed", conclusion="success")]
        result = {item["id"]: item["action"] for item in advise_ci(data)}
        self.assertEqual(result, {1: "check_supersession", 2: "check_capacity", 3: "check_capacity"})

    def test_failed_tests_do_not_become_retry_candidates(self):
        runs = [{"databaseId": i, "status": "completed", "conclusion": outcome, "headSha": "sha", "attempt": attempt}
                for i, (outcome, attempt) in enumerate([("failure", 1), ("timed_out", 1), ("timed_out", 2),
                                                       ("cancelled", 1), ("action_required", 1)])]
        result = {item["id"]: item["action"] for item in advise_ci(runs)}
        self.assertEqual(result, {0: "inspect_failure", 1: "review_retry", 2: "investigate",
                                  3: "inspect_cancellation", 4: "check_gate"})
