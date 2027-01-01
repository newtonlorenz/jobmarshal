"""Public coordinator contract. One handle call per independent worker transaction."""

import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from jobmarshal.ci_leases import handle


def task(name, safe=False, runner="east"):
    return {"id": name, "runner": runner, "slot": 0, "seconds": 2, "memory_mib": 512,
            "replay_safe": safe, "alternatives": [{"runner": "west", "slot": 0}] if safe else []}


class Coordinator(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.job = {"run": "build-151", "manifest": "f" * 64}
        self.owner = {"runner": "east", "slot": 0, "worker": "first"}
        self.other = {"runner": "west", "slot": 0, "worker": "standby"}

    def send(self, action, now=100, **fields):
        return handle(self.directory, {**self.job, "action": action, **fields}, now=now)

    def start(self, *assignments, **options):
        runners = [{"id": name, "available_mib": 4096, "reserve_mib": 512} for name in ("east", "west")]
        return self.send("init", plan={"assignments": list(assignments), "held": [], "runners": runners},
                         lease_seconds=10, max_attempts=2, **options)

    def claim(self, now=100, **fields):
        return self.send("claim", now, **{**self.owner, **fields})

    def launch(self, lease, now=100, headroom=3584):
        reply = self.send("heartbeat", now, **lease, headroom_mib=headroom)
        self.assertEqual(reply["status"], "ok")

    def finish(self, lease, now=101, **changes):
        result = {"id": lease["id"], "runner": lease["runner"], "status": "passed",
                  "seconds": 1.0, "memory_mib": 128, "exit_code": 0, **changes}
        return self.send("finish", now, **lease, result=result)

    def test_concurrent_claim_and_reconnect(self):
        self.start(task("a"), task("b"))
        with ThreadPoolExecutor(max_workers=8) as pool:
            responses = list(pool.map(lambda i: self.claim(worker=f"worker-{i}"), range(12)))
        winners = [row for row in responses if row["status"] == "leased"]
        self.assertEqual(len(winners), 1)
        first = winners[0]
        self.assertEqual(first["id"], "a")
        self.assertEqual(self.claim(102, worker=first["worker"]), first)
        self.assertEqual(self.send("status", 102)["pending"], 2)
        self.assertNotIn(first["token"], json.dumps(self.send("status", 102)))
        self.launch(first, 102)
        self.finish(first, 103)
        self.assertEqual(self.claim(104)["id"], "b")

    def test_cross_run_slot_conflict(self):
        self.start(task("a"))
        lease = self.claim()
        self.start(task("b"), run="another")
        self.assertEqual(self.claim(run="another")["status"], "idle")
        self.launch(lease)
        self.finish(lease)
        self.assertEqual(self.claim(102, run="another")["id"], "b")

    def test_different_runs_compete_for_the_same_runner_memory(self):
        for slot in (0, 1):
            self.send("init", run=f"run-{slot}", plan={
                "assignments": [{**task("a"), "memory_mib": 900, "slot": slot}],
                "runners": [{"id": "east", "available_mib": 1024, "reserve_mib": 0}]})
        def claim_slot(slot):
            return self.claim(run=f"run-{slot}", slot=slot, worker=f"worker-{slot}")
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(claim_slot, [0, 1]))
        self.assertCountEqual([row["status"] for row in outcomes], ["idle", "leased"])
        first = next(row for row in outcomes if row["status"] == "leased")
        self.launch(first)
        self.finish(first)
        self.assertEqual(claim_slot(1 - first["slot"])["status"], "leased")

    def test_least_active_budget_includes_reserve(self):
        self.send("init", plan={"assignments": [task("a")],
                                "runners": [{"id": "east", "available_mib": 1024, "reserve_mib": 64}]})
        self.start({**task("b"), "slot": 1}, run="larger")
        first = self.claim()
        self.assertEqual(self.claim(run="larger", slot=1)["status"], "idle")
        self.launch(first)
        self.finish(first)
        self.assertEqual(self.claim(102, run="larger", slot=1)["status"], "leased")

    def test_finish_requires_launch_and_launch_requires_valid_headroom(self):
        self.start(task("a"))
        lease = self.claim()
        with self.assertRaises(ValueError):
            self.finish(lease)
        for fields in ({}, {"headroom_mib": -1}, {"headroom_mib": True}, {"headroom_mib": 512.0}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.send("heartbeat", **lease, **fields)
        self.assertEqual(self.send("heartbeat", **lease, headroom_mib=511)["status"], "declined")
        with self.assertRaises(ValueError):
            self.finish(lease)
        replacement = self.claim(102)
        self.assertEqual(replacement["attempt"], 1)
        self.launch(replacement, 102, 512)
        self.send("heartbeat", 110, **replacement)
        self.finish(replacement, 113)

    def test_concurrent_launch_rechecks_shared_memory_without_livelock(self):
        self.start(task("a"))
        self.start({**task("b"), "slot": 1}, run="another")
        leases = [self.claim(), self.claim(run="another", slot=1)]

        def launch(lease):
            return self.send("heartbeat", 101, **lease, headroom_mib=900)["status"]

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(launch, leases))
        self.assertCountEqual(outcomes, ["ok", "declined"])
        winner = leases[outcomes.index("ok")]
        loser = leases[outcomes.index("declined")]
        retry = {"run": loser["run"], "slot": loser["slot"]}
        self.assertEqual(self.claim(102, **retry)["status"], "idle")
        self.finish(winner, 103)
        replacement = self.claim(104, **retry)
        self.assertEqual(replacement["attempt"], 1)
        self.launch(replacement, 104, 512)

    def test_launch_respects_another_active_budget_even_with_fresh_high_headroom(self):
        self.start(task("a"), {**task("b"), "slot": 1})
        first, second = self.claim(), self.claim(slot=1)
        self.launch(first, 101, 800)
        self.assertEqual(self.send("heartbeat", 102, **second, headroom_mib=4096)["status"], "declined")
        self.assertEqual(self.send("status", 102)["counts"]["queued"], 1)

    def test_busy_time_unions_slots_includes_lost_attempts_and_charges_standby(self):
        plan = {"assignments": [task("a", True), {**task("b"), "slot": 1}],
                "runners": [{"id": name, "available_mib": 4096, "reserve_mib": 0, "cost_per_hour": rate}
                            for name, rate in [("east", 360), ("west", 720)]]}
        self.send("init", plan=plan, lease_seconds=10)
        lost, other = self.claim(), self.claim(slot=1)
        self.launch(lost, 101)
        self.launch(other, 103)
        self.assertEqual(self.send("status", 104)["busy_seconds"], 3)
        self.send("heartbeat", 106, **lost)
        self.finish(other, 107)
        standby = self.claim(120, **self.other)
        self.launch(standby, 121)
        self.finish(standby, 123)
        self.finish(standby, 124)
        report = self.send("status", 130)
        self.assertEqual(report["runner_busy_seconds"], {"east": 15, "west": 2})
        self.assertEqual(report["busy_seconds"], 17)
        self.assertEqual(report["estimated_cost"], 1.9)
        self.assertEqual(report["replays"], 1)
        plan["runners"][0]["cost_per_hour"] = 0
        with self.assertRaises(ValueError):
            self.send("init", 131, plan=plan, lease_seconds=10)

    def test_unknown_rate_is_not_free_and_time_zero_is_valid(self):
        self.start(task("a"), now=0)
        lease = self.claim(0)
        self.launch(lease, 0)
        self.finish(lease, 1)
        report = self.send("status", 2)
        self.assertIsNone(report["estimated_cost"])
        self.assertEqual(report["busy_seconds"], 1)
        self.assertEqual(report["replays"], 0)

    def test_pass_requires_an_explicit_clean_exit(self):
        self.start(task("a"))
        lease = self.claim()
        self.launch(lease)
        for fields in ({}, {"exit_code": 0, "reason": "timeout"}, {"exit_code": False}, {"exit_code": None}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.send("finish", 101, **lease, result={"id": "a", "runner": "east", "seconds": 1,
                                                        "status": "passed", **fields})
        self.finish(lease)

    def test_early_decline_releases_slot_and_does_not_consume_attempt(self):
        self.start(task("a"))
        first = self.claim()
        self.assertEqual(self.send("decline", 101, **first)["status"], "ok")
        self.assertEqual(self.send("decline", 102, **first)["status"], "ok")
        second = self.claim(103, worker="replacement")
        self.assertEqual(second["attempt"], 1)
        self.assertNotEqual(first["token"], second["token"])
        with self.assertRaises(ValueError):
            self.send("decline", 104, **first)
        self.launch(second, 105)
        with self.assertRaises(ValueError):
            self.send("decline", 106, **second)
        self.finish(second, 107)

    def test_expired_high_priority_standby_precedes_lower_priority_primary(self):
        self.start({**task("high", True), "priority": 50}, task("low", runner="west"))
        self.claim()
        self.assertEqual(self.claim(110, **self.other)["id"], "high")

    def test_heartbeat_expiry_and_stale_writer(self):
        self.start(task("a", True))
        first = self.claim()
        self.launch(first, 109)
        self.assertEqual(self.claim(110, **self.other)["status"], "idle")
        second = self.claim(119, **self.other)
        self.assertEqual(second["attempt"], 2)
        self.assertNotEqual(first["token"], second["token"])
        with self.assertRaises(ValueError):
            self.send("heartbeat", 119, **first)
        with self.assertRaises(ValueError):
            self.finish(first, 119)
        self.launch(second, 119)
        self.finish(second, 120)
        summary = self.send("status", 120)
        self.assertEqual(summary["status"], "passed")
        self.assertEqual([r["runner"] for r in summary["results"]], ["west"])

    def test_bounded_recovery_and_default_no_replay(self):
        for safe in (False, True):
            with self.subTest(safe=safe):
                self.job["run"] = f"safe-{safe}"
                self.start(task("a", safe))
                self.claim()
                if safe:
                    self.assertEqual(self.claim(110, **self.other)["attempt"], 2)
                self.assertEqual(self.claim(120)["status"], "done")
                self.assertEqual(self.send("status", 120)["status"], "uncertain")

    def test_standby_can_take_an_unclaimed_safe_task_only_after_grace(self):
        self.start(task("a", True), task("b"))
        self.assertEqual(self.claim(109, **self.other)["status"], "idle")
        lease = self.claim(110, **self.other)
        self.assertEqual((lease["id"], lease["attempt"]), ("a", 1))
        self.launch(lease, 110)
        self.finish(lease, 111)
        self.assertEqual(self.claim(112, **self.other)["status"], "idle")

    def test_failed_tests_are_terminal_without_hiding_outstanding_work(self):
        self.start(task("a", True), task("b"))
        first = self.claim()
        self.launch(first)
        self.finish(first, status="failed", exit_code=1)
        self.assertEqual(self.finish(first, status="failed", exit_code=1)["status"], "ok")
        with self.assertRaises(ValueError):
            self.finish(first)
        self.assertEqual(self.send("status", 102)["status"], "pending")
        second = self.claim(103)
        self.assertEqual(second["id"], "b")
        self.launch(second, 103)
        self.finish(second, 104, memory_mib=None, cpu_seconds=None)
        self.assertEqual(self.claim(111)["status"], "done")
        summary = self.send("status", 112)
        self.assertEqual(summary["status"], "failed")
        self.assertEqual(len(summary["results"]), 2)
        self.assertEqual(self.start(task("a", True), task("b"))["status"], "failed")

    def test_manifest_and_result_binding(self):
        self.start(task("a"))
        with self.assertRaises(ValueError):
            self.start(task("b"))
        with self.assertRaises(ValueError):
            self.claim(manifest="a" * 64)
        lease = self.claim()
        with self.assertRaises(ValueError):
            self.send("heartbeat", **{**lease, "manifest": "b" * 64})
        with self.assertRaises(ValueError):
            self.send("heartbeat", **{**lease, "worker": "impostor"})
        self.launch(lease)
        for fields in ({"runner": "west"}, {"id": "b"}, {"status": "unknown"}, {"exit_code": 1},
                       {"seconds": float("nan")}, {"memory_mib": -1}, {"status": "passed", "seconds": False}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.finish(lease, **fields)
        self.finish(lease)
        self.assertEqual(self.send("status", 102)["manifest"], self.job["manifest"])

    def test_standby_uses_its_own_reserve(self):
        plan = {"assignments": [task("a", True)], "runners": [
            {"id": "east", "reserve_mib": 512, "available_mib": 1024},
            {"id": "west", "reserve_mib": 2048, "available_mib": 4096}]}
        self.send("init", plan=plan, lease_seconds=10)
        self.assertEqual(self.claim()["reserve_mib"], 512)
        self.assertEqual(self.claim(110, **self.other)["reserve_mib"], 2048)
        plan["runners"][1]["reserve_mib"] = 0
        with self.assertRaises(ValueError):
            self.send("init", plan=plan, lease_seconds=10)

    def test_error_is_terminal_and_lease_does_not_revive(self):
        self.start(task("a", True))
        first = self.claim()
        self.launch(first)
        self.finish(first, status="error", exit_code=None, reason="timeout")
        with self.assertRaises(ValueError):
            self.send("heartbeat", 102, **first)
        self.assertEqual(self.claim(120, **self.other)["status"], "done")
        self.assertEqual(self.send("status", 120)["status"], "failed")

    def test_expired_claim_cannot_be_kept_alive_by_late_heartbeat(self):
        self.start(task("a"))
        first = self.claim()
        with self.assertRaises(ValueError):
            self.send("heartbeat", 110, **first)
        with self.assertRaises(ValueError):
            self.finish(first, 111)
        self.assertEqual(self.send("status", 112)["counts"]["uncertain"], 1)

    def test_missing_coordinator_record_cannot_turn_a_partial_run_green(self):
        self.start(task("a"), task("b"))
        lease = self.claim()
        self.launch(lease)
        self.finish(lease)
        db = sqlite3.connect(self.directory / "ci-leases.sqlite3")
        self.addCleanup(db.close)
        with db:
            db.execute("DELETE FROM tasks WHERE id='b'")
        with self.assertRaises(ValueError):
            self.send("status", 102)

    def test_partial_plan_is_rolled_back(self):
        with self.assertRaises(ValueError):
            self.start(task("a"), task("a"))
        self.start(task("b"))
        self.assertEqual(self.claim()["id"], "b")

    def test_fail_closed_on_invalid_plan(self):
        for plan in ({"assignments": []}, {"assignments": [task("a")], "held": ["missing"]},
                     {"assignments": [task("a"), task("a")]}, {"assignments": [task("../../file")]},
                     {"assignments": [{**task("a"), "replay_safe": 1}]}):
            with self.subTest(plan=plan), self.assertRaises(ValueError):
                self.send("init", plan=plan)
        with self.assertRaises(ValueError):
            self.claim()
