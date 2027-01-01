"""Public contract for CI forecasting, placement and replay capacity."""

import unittest
from copy import deepcopy
from random import Random

from jobmarshal.ci_plan import plan


NOW = 10000


def runner(name="east", **changes):
    return {"id": name, "checked_at": NOW, "available_mib": 4096, "slots": 2, **changes}


def task(name="build", **changes):
    return {"id": name, **changes}


def preview(tasks, runners, **changes):
    return plan({"tasks": tasks, "runners": runners, **changes}, now=NOW)


class Planning(unittest.TestCase):
    def test_longest_first_beats_round_robin_without_reordering_the_spec(self):
        spec = {"tasks": [task(k, seconds=t) for k, t in zip("abcd", (10, 2, 8, 4))],
                "runners": [runner()]}
        before = deepcopy(spec)
        result = plan(spec, NOW)
        self.assertEqual(result["baseline_seconds"], 18)
        self.assertEqual(result["estimated_seconds"], 12)
        self.assertTrue(result["complete"])
        self.assertEqual(sorted(a["id"] for a in result["assignments"]), list("abcd"))
        self.assertEqual(plan(spec, NOW), result)
        self.assertEqual(spec, before)

    def test_retain_round_robin_if_a_longest_first_order_would_be_slower(self):
        # Greedily splitting the pair of threes between slots gives 7 vs 5.
        tasks = [task(str(i), seconds=t) for i, t in enumerate((2, 3, 2, 3, 2))]
        result = preview(tasks, [runner()])
        self.assertEqual(result["estimated_seconds"], 6)
        self.assertEqual(result["strategy"], "round_robin")

    def test_priorities_beat_prediction_and_ties_are_stable_across_discovery_order(self):
        tasks = [task("slow", seconds=80), task("hotfix", seconds=3, priority=80)]
        hosts = [runner("west", slots=1), runner("east", slots=1)]
        plan_a = preview(tasks, hosts)
        self.assertEqual(plan_a, preview(tasks, hosts[::-1]))
        self.assertEqual([(a["id"], a["runner"]) for a in plan_a["assignments"]],
                         [("hotfix", "east"), ("slow", "west")])

    def test_history_normalises_runner_speed_and_ignores_failures_and_missing_peaks(self):
        hosts = [runner("large", speed=2), runner("small", slots=1, available_mib=1024)]
        history = [dict(id="compile", runner="large", status="passed", seconds=10, memory_mib=800),
                   dict(id="compile", runner="small", status="passed", seconds=20, memory_mib=None),
                   dict(id="compile", runner="large", status="failed", seconds=9999, memory_mib=99999)]
        result = preview([task("compile")], hosts, history=history)
        assignment, = result["assignments"]
        self.assertEqual(assignment["runner"], "large")
        self.assertEqual(assignment["seconds"], 10)
        self.assertEqual(assignment["memory_mib"], 1000)
        self.assertEqual(assignment["samples"], 2)

    def test_reserve_and_concurrent_peaks_survive_slow_or_reordered_work(self):
        tasks = [task("tiny", memory_mib=100, priority=9), task("other", memory_mib=200, priority=9),
                 task("large", memory_mib=950), task("oversize", memory_mib=1001)]
        result = preview(tasks, [runner(slots=3, reserve_mib=512, available_mib=1512)])
        self.assertFalse(result["complete"])
        self.assertEqual([x["id"] for x in result["held"]], ["oversize"])
        self.assertIn("memory", str(result["held"]))
        self.assertEqual(len(result["assignments"]), 3)
        self.assertEqual({a["slot"] for a in result["assignments"]}, {0})
        self.assertIsNone(result["estimated_seconds"])

    def test_history_window_does_not_discount_the_declared_minimum_memory(self):
        samples = [dict(id="compile", runner="east", status="passed", seconds=999, memory_mib=99999)]
        samples += [dict(id="compile", runner="east", status="passed", seconds=4, memory_mib=20)] * 20
        result = preview([task("compile", memory_mib=320)], [runner()], history=samples)
        assignment, = result["assignments"]
        self.assertEqual((assignment["memory_mib"], assignment["samples"]), (320, 20))

    def test_disabled_freshness_capability_and_pressure_guards(self):
        for changes in ({"online": False}, {"checked_at": NOW - 61}, {"checked_at": NOW + 6},
                        {"available_mib": None}, {"slots": 0}, {"labels": ["arm64"]},
                        {"memory_full_avg60": 5.1}, {"memory_full_avg60": None}):
            with self.subTest(changes=changes):
                host = runner(**{"labels": ["linux"], "memory_full_avg60": 5, **changes})
                result = preview([task(labels=["linux"])], [host], max_memory_full_avg60=5)
                self.assertEqual(result["assignments"], [])
                self.assertFalse(result["complete"])
                self.assertTrue(result["held"][0]["reasons"])

    def test_freshness_accepts_exact_snapshot_limits(self):
        for checked_at in (NOW - 60, NOW + 5):
            with self.subTest(checked_at=checked_at):
                result = preview([task()], [runner(checked_at=checked_at)])
                self.assertTrue(result["complete"])
                assignment, = result["assignments"]
                self.assertEqual((assignment["id"], assignment["runner"]), ("build", "east"))
                self.assertEqual(result["held"], [])

    def test_waiting_for_a_missing_host_does_not_block_independent_tasks(self):
        result = preview([task("gpu", labels=["gpu"]), task("unit")],
                         [runner("gpu", online=False, labels=["gpu"]), runner()])
        self.assertEqual([a["id"] for a in result["assignments"]], ["unit"])
        self.assertEqual([a["id"] for a in result["held"]], ["gpu"])

    def test_cost_is_per_active_host_hour_and_unknown_rates_are_not_free(self):
        tasks = [task("one", seconds=360), task("two", seconds=360)]
        hosts = [runner("fast", speed=2, cost_per_hour=10), runner("cheap", cost_per_hour=1)]
        fast = preview(tasks, hosts)
        self.assertEqual(fast["estimated_seconds"], 180)
        self.assertEqual(fast["estimated_cost"], .5)
        cheap = preview(tasks, hosts + [runner("unknown", speed=10, cost_per_hour=None)], objective="cost")
        self.assertEqual(cheap["estimated_seconds"], 360)
        self.assertEqual(cheap["estimated_cost"], .1)

    def test_unknown_rate_is_neither_a_discount_nor_a_bill(self):
        self.assertIsNone(preview([task()], [runner()])["estimated_cost"])
        self.assertFalse(preview([task()], [runner()], objective="cost")["complete"])
        free = preview([task()], [runner(cost_per_hour=0)], objective="cost")
        self.assertEqual(free["estimated_cost"], 0)

    def test_replay_never_uses_an_incompatible_stale_or_overcommitted_peer(self):
        hosts = [runner("large", speed=3, labels=["linux"]), runner("peer", labels=["linux"]),
                 runner("small", available_mib=700, labels=["linux"]),
                 runner("stale", checked_at=NOW - 61, labels=["linux"]), runner("other")]
        safe, unsafe = preview([task("a", labels=["linux"], replay_safe=True), task("b")], hosts)["assignments"]
        self.assertEqual(safe["alternatives"], [{"runner": "peer", "slot": 0}])
        self.assertEqual(unsafe["alternatives"], [])

    def test_mixed_fleet_never_double_spends_headroom_even_during_recovery(self):
        random = Random(23)
        for _ in range(50):
            tasks = [task(str(i), seconds=random.randint(1, 100), memory_mib=random.randint(100, 2000),
                          replay_safe=True, priority=random.randrange(3)) for i in range(16)]
            hosts = [runner(name, slots=random.randint(1, 5), available_mib=random.randint(800, 8192),
                            cost_per_hour=random.randrange(10)) for name in ("alpha", "beta", "gamma")]
            result = preview(tasks, hosts, objective=random.choice(["time", "cost"]))
            peaks = {host["id"]: [0] * host["slots"] for host in hosts}
            for item in result["assignments"]:
                for placement in [item, *item["alternatives"]]:
                    slots, index = peaks[placement["runner"]], placement["slot"]
                    slots[index] = max(slots[index], item["memory_mib"])
            for host in hosts:
                self.assertLessEqual(sum(peaks[host["id"]]) + 512, host["available_mib"])

    def test_alternatives_include_other_concurrent_slot_reservations(self):
        hosts = [runner("a", available_mib=1512, labels=["local"]), runner("b", speed=10)]
        tasks = [task(i, labels=["local"], memory_mib=500, priority=10) for i in ("x", "y")]
        tasks.append(task("huge", memory_mib=700, replay_safe=True))
        result = preview(tasks, hosts)
        self.assertEqual(result["assignments"][-1]["runner"], "b")
        peaks = {a["slot"]: a["memory_mib"] for a in result["assignments"] if a["runner"] == "a"}
        for choice in result["assignments"][-1]["alternatives"]:
            self.assertLessEqual(700 + sum(v for k, v in peaks.items() if k != choice["slot"]), 1000)

    def test_pressure_changes_ranking_and_invalid_policy_is_rejected(self):
        result = preview([task()], [runner("a", io_full_avg60=30), runner("b", io_full_avg60=1)])
        self.assertEqual(result["assignments"][0]["runner"], "b")
        for spec in ({"tasks": [task(), task()]}, {"runners": [runner(), runner()]},
                     {"tasks": [task("x;rm")]}, {"tasks": [task(replay_safe="yes")]},
                     {"tasks": [task(memory_mib=True)]}, {"tasks": [task(labels="linux")]},
                     {"tasks": [task(seconds=float("nan"))]}, {"runners": [runner(speed=0)]},
                     {"objective": "invalid"}, {"max_cpu_some_avg60": float("inf")}):
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                plan({"tasks": [task()], "runners": [runner()], **spec}, NOW)
