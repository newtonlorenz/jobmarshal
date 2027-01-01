"""Plan whole waves against independent, synthetic dispatcher inventories."""

from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

from jobmarshal.fleet import collect, plan

if __package__:
    from .test_coordination import UNIT, snapshot
else:
    from test_coordination import UNIT, snapshot


NOW = 1_800_000_000
INDEX = "index.service"


def inventory(host, memory=4096, *, legacy=False):
    data = snapshot(memory, legacy=legacy)
    data.update(host=host, checked_at=NOW, max_parallel=1, reserve_mib=256)
    data["resources"]["total_mib"] = 8192
    render, dispatcher = data["jobs"]
    dispatcher["queue"] = {}
    render["policy"].update(memory_mib=512, lane="render")
    render["shadow"]["predicted_mib"] = 512
    index = deepcopy(render)
    index["unit"] = INDEX
    index["policy"]["lane"] = "index"
    data["jobs"].append(index)
    return data


def request(unit, *aliases):
    return {"unit": unit, "hosts": {h: {"seconds": 20, "transfer_seconds": 0} for h in aliases}}


class FleetPlan(unittest.TestCase):
    def setUp(self):
        self.snapshots = {"east": inventory("compute-a"), "west": inventory("compute-b", 2048)}
        self.render = request(UNIT, "east", "west")
        self.spec = {"requests": [self.render]}

    def test_keep_the_only_eligible_slot_free_for_a_constrained_peer(self):
        self.spec["requests"].append(request(INDEX, "east"))
        before = deepcopy((self.spec, self.snapshots))
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["status"], "preview")
        self.assertEqual(result["baseline"]["assignments"], {UNIT: "east"})
        self.assertEqual(result["baseline"]["metrics"]["held"], 1)
        self.assertEqual(result["assignments"], {UNIT: "west", INDEX: "east"})
        self.assertEqual(result["metrics"]["placed"], 2)
        self.assertEqual((self.spec, self.snapshots), before)

    def test_faster_machine_loses_when_transfer_would_miss_the_deadline(self):
        self.render["deadline_seconds"] = 20
        self.render["hosts"]["east"].update(seconds=8, transfer_seconds=13)
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["assignments"], {UNIT: "west"})
        self.assertEqual(result["metrics"]["deadlines_met"], 1)
        self.assertEqual(result["baseline"]["metrics"]["deadlines_missed"], 1)
        self.assertEqual(result["baseline"]["metrics"]["transfer_seconds"], 13)

    def test_one_host_cannot_admit_two_eligible_jobs_into_the_same_lane(self):
        east = self.snapshots["east"]
        east["max_parallel"] = 2
        east["jobs"][2]["policy"]["lane"] = "render"
        self.spec["requests"] = [request(UNIT, "east"), dict(request(INDEX, "east"), priority=90)]
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["assignments"], {INDEX: "east"})
        self.assertEqual(result["metrics"]["held"], 1)

    def test_unavailable_stale_or_aliased_peer_invalidates_the_wave(self):
        east, west = self.snapshots["east"], self.snapshots["west"]
        self.assertEqual(plan(self.spec, {"east": east}, NOW)["status"], "held")
        for peer in (None, {}, dict(west, checked_at=NOW - 61), dict(west, checked_at=NOW + 6),
                     dict(west, host="compute-a")):
            with self.subTest(peer=peer and peer.get("checked_at")):
                data = {**self.snapshots, "west": peer}
                result = plan(self.spec, data, NOW)
                self.assertEqual(result["status"], "held")
                self.assertEqual(result["assignments"], {})

    def test_ownership_on_a_non_destination_still_prevents_a_duplicate(self):
        self.render["hosts"].pop("west")
        self.assertEqual(plan(self.spec, self.snapshots, NOW)["assignments"], {UNIT: "east"})
        west = self.snapshots["west"]["jobs"][0]
        timer = {"unit": "render.timer", "target": "jobmarshal-request@" + UNIT, "active": "active"}
        for change in ({"timers": [timer]}, {"policy": dict(west["policy"], after_start_seconds=60)},
                       {"queue": {"state": "uncertain"}}, {"queue": {"state": "queued"}},
                       {"queue": {"paused": True}},
                       {"systemd": dict(west["systemd"], ActiveState="activating")}):
            with self.subTest(change=next(iter(change))):
                data = deepcopy(self.snapshots)
                data["west"]["jobs"][0].update(change)
                result = plan(self.spec, data, NOW)
                self.assertEqual(result["status"], "held")
                self.assertEqual(result["assignments"], {})

    def test_other_local_backlog_only_protects_its_own_host(self):
        self.snapshots["east"]["jobs"][2]["queue"] = {"state": "retry_wait", "retry_at": NOW + 100}
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["assignments"], {UNIT: "west"})
        self.assertTrue(result["requests"][0]["held"]["east"])

    def test_only_verified_successes_can_replace_missing_estimates(self):
        self.render["hosts"] = {"east": {"transfer_seconds": 4}}
        successful = {"state": "succeeded", "verification": "verified", "duration_seconds": 10}
        runs = [successful, successful, dict(successful, verification="exit_only"),
                dict(successful, state="failed")]
        self.snapshots["east"]["jobs"][0]["queue"]["recent_runs"] = runs
        held = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(held["status"], "held")
        self.assertTrue(held["requests"][0]["held"]["east"])
        runs.append(successful)
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["assignments"], {UNIT: "east"})
        candidate = result["requests"][0]["candidates"]["east"]
        self.assertGreaterEqual(candidate["seconds"], 10)
        self.assertEqual(result["metrics"]["makespan_seconds"], candidate["seconds"] + 4)

    def test_verified_history_overrides_cold_estimate_for_that_host_only(self):
        self.snapshots["east"]["jobs"][0]["queue"]["recent_runs"] = [
            {"state": "succeeded", "verification": "verified", "duration_seconds": 50} for _ in range(3)]
        self.render["hosts"]["east"]["seconds"] = 1
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["assignments"], {UNIT: "west"})
        candidates = result["requests"][0]["candidates"]
        self.assertEqual(candidates["east"]["seconds"], 50)
        self.assertEqual(candidates["west"]["seconds"], 20)

    def test_transfer_time_counts_against_protected_timer_window(self):
        east = self.snapshots["east"]
        east["jobs"][0]["policy"]["reserve_before"] = {"index.timer": 5}
        east["jobs"][2]["timers"] = [{"unit": "index.timer", "target": INDEX, "active": "active",
                                      "next": (NOW + 25) * 10**6}]
        self.assertEqual(plan(self.spec, self.snapshots, NOW)["assignments"], {UNIT: "east"})
        self.render["hosts"]["east"]["transfer_seconds"] = 6
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["assignments"], {UNIT: "west"})
        self.assertTrue(result["requests"][0]["held"]["east"])

    def test_legacy_dispatcher_requires_an_explicit_host_decision(self):
        data = {"east": inventory("compute-a", legacy=True)}
        spec = {"requests": [request(UNIT, "east")]}
        self.assertEqual(plan(spec, data, NOW, legacy=True)["assignments"], {UNIT: "east"})
        del data["east"]["jobs"][0]["shadow"]
        self.assertEqual(plan(spec, data, NOW, legacy=True)["status"], "held")

    def test_reject_ambiguous_units_and_invalid_costs_before_planning(self):
        for requests in ([], [self.render, self.render], [request("render.timer", "east")],
                         [dict(self.render, priority=True)], [dict(self.render, deadline_seconds=-1)],
                         [request(UNIT, "-o")], [request(UNIT)]):
            with self.subTest(requests=requests), self.assertRaises(ValueError):
                plan({"requests": requests}, self.snapshots, NOW)
        for cost in ({"seconds": 10}, {"seconds": 0, "transfer_seconds": 1},
                     {"transfer_seconds": -1}, {"transfer_seconds": False}):
            with self.subTest(cost=cost), self.assertRaises(ValueError):
                plan({"requests": [{"unit": UNIT, "hosts": {"east": cost}}]}, self.snapshots, NOW)


    def test_collection_only_reads_operator_approved_inventories(self):
        calls = []

        def read(alias, command, *, legacy):
            calls.append((alias, command))
            return dict(self.snapshots[alias], checked_at=int(time.time()))

        with self.assertRaises(ValueError):
            collect(self.spec, ["east"], transport=read)
        self.assertEqual(calls, [])
        result = collect(self.spec, ["east", "west"], transport=read)
        self.assertEqual(result["status"], "preview")
        self.assertCountEqual(calls, [("east", "inventory"), ("west", "inventory")])

    def test_replay_cli_is_offline_and_rejects_duplicate_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            spec, data = Path(directory) / "manifest.json", Path(directory) / "replay.json"
            data.write_text(json.dumps({"as_of": NOW, "snapshots": self.snapshots}))
            command = [sys.executable, "-m", "jobmarshal", "fleet-plan", str(spec), "--replay", str(data)]
            spec.write_text(json.dumps(self.spec))
            result = json.loads(subprocess.check_output(command))
            self.assertTrue(result["replay"])
            self.assertEqual(result["assignments"], {UNIT: "east"})
            self.assertEqual(result["remaining"]["east"]["available_mib"], 3584)
            self.assertEqual(result["remaining"]["east"]["slots"], 0)
            spec.write_text('{"requests":[],"requests":[]}')
            failure = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(failure.returncode, 0)
            self.assertIn("duplicate JSON field", failure.stderr)

    def test_later_unit_observation_can_veto_earlier_shadow_decision(self):
        east = self.snapshots["east"]
        east["max_parallel"] = 2
        peer = east["jobs"][2]
        peer["policy"]["lane"] = "render"
        peer["systemd"]["ActiveState"] = "activating"
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["assignments"], {UNIT: "west"})
        self.assertIn(INDEX, result["requests"][0]["held"]["east"][0])

    def test_dependency_must_still_be_fresh_at_projected_start(self):
        east = self.snapshots["east"]
        east["jobs"][0]["policy"]["depends_on"] = {INDEX: 60}
        east["jobs"][2]["queue"] = {"state": "succeeded", "last_run": {"completed_at": NOW - 55}}
        for at, transfer, expected in ((NOW, 5, "east"), (NOW, 6, "west"), (NOW + 6, 0, "west")):
            with self.subTest(at=at, transfer=transfer):
                self.render["hosts"]["east"]["transfer_seconds"] = transfer
                self.render["hosts"]["west"]["seconds"] = 40
                self.assertEqual(plan(self.spec, self.snapshots, at)["assignments"], {UNIT: expected})

    def test_cannot_infer_upstream_expiry_or_refresh_remote_files(self):
        self.snapshots["east"]["jobs"][0]["policy"]["upstream_receipt"] = {"path": "/remote/receipt"}
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["assignments"], {UNIT: "west"})

    def test_transfer_must_not_claim_capacity_needed_by_an_incoming_local_job(self):
        peer = self.snapshots["east"]["jobs"][2]
        peer["timers"] = [{"unit": "index.timer", "active": "active", "next": (NOW + 5) * 10**6}]
        self.render["hosts"]["east"].update(seconds=1, transfer_seconds=5)
        result = plan(self.spec, self.snapshots, NOW)
        self.assertEqual(result["assignments"], {UNIT: "west"})
        self.assertIn("local timer due before projected start", result["requests"][0]["held"]["east"])

    def test_protected_time_includes_transfer_before_the_learned_window(self):
        east = self.snapshots["east"]
        job = east["jobs"][0]
        job["policy"]["reserve_before"] = {"index.timer": 10}
        job["queue"]["successful_durations"] = [40]
        east["jobs"][2]["timers"] = [{"unit": "index.timer", "active": "active", "next": (NOW + 55) * 10**6}]
        self.render["hosts"]["east"]["transfer_seconds"] = 6
        self.assertEqual(plan(self.spec, self.snapshots, NOW)["assignments"], {UNIT: "west"})

    def test_held_request_identifies_the_actual_capacity_conflict(self):
        self.spec["requests"] = [request(UNIT, "east"), request(INDEX, "east")]
        result = plan(self.spec, self.snapshots, NOW)
        self.assertIn("dispatcher slots allocated", result["requests"][1]["held"]["east"])
        self.assertEqual(result["remaining"]["east"]["units"], [UNIT])
