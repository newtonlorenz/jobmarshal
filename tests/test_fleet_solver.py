"""One-wave placement with invented, already eligible services."""

from copy import deepcopy
import unittest

from jobmarshal.fleet_solver import metrics, solve


def capacity(**changes):
    return {"slots": 2, "available_mib": 1024, "reserve_mib": 128, "cpu_slots": 2, **changes}


def candidate(**changes):
    return {"seconds": 20, "transfer_seconds": 0, "memory_mib": 128, "cpu_slots": 1,
            "conflicts": [], "min_available_mib": 0, "score": 1, **changes}


def request(unit, priority=50, deadline=None, **candidates):
    return {"unit": unit, "priority": priority, "deadline_seconds": deadline, "candidates": candidates}


class FleetSolver(unittest.TestCase):
    def test_one_host_is_the_only_option_for_a_peer(self):
        requests = [request("render", east=candidate(score=2), west=candidate()),
                    request("index", east=candidate())]
        hosts = {"east": capacity(slots=1), "west": capacity(slots=1)}
        inputs = deepcopy((requests, hosts))
        chosen, greedy = solve(requests, hosts)
        self.assertEqual(greedy, {"render": "east"})
        self.assertEqual(chosen, {"render": "west", "index": "east"})
        self.assertEqual((requests, hosts), inputs)

    def test_priorities_beat_coverage_in_lower_tiers(self):
        requests = [request("report", west=candidate()), request("render", west=candidate()),
                    request("sync", priority=51, west=candidate(cpu_slots=2))]
        chosen, greedy = solve(requests, {"west": capacity()})
        self.assertEqual(greedy, {"report": "west", "render": "west"})
        self.assertEqual(chosen, {"sync": "west"})

    def test_fifo_prevents_cherry_picking_short_jobs_or_skipping_a_late_job(self):
        for deadline in (None, 5):
            with self.subTest(deadline=deadline):
                requests = [request("z-long", deadline=deadline, east=candidate(seconds=100)),
                            request("a-short", east=candidate(seconds=1))]
                chosen, _ = solve(requests, {"east": capacity(slots=1)})
                self.assertEqual(chosen, {"z-long": "east"})
                reverse, _ = solve(requests[::-1], {"east": capacity(slots=1)})
                self.assertEqual(reverse, {"a-short": "east"})

    def test_fifo_yields_to_an_achievable_deadline(self):
        requests = [request("first", east=candidate(seconds=10)),
                    request("next", deadline=30, east=candidate(seconds=30))]
        chosen, _ = solve(requests, {"east": capacity(slots=1)})
        self.assertEqual(chosen, {"next": "east"})

    def test_transfer_time_and_deadlines_can_outweigh_shorter_makespan(self):
        requests = [request("sync", deadline=10, west=candidate(seconds=2, transfer_seconds=9),
                            east=candidate(seconds=8, transfer_seconds=2)),
                    request("render", east=candidate(seconds=12), west=candidate(seconds=30))]
        chosen, _ = solve(requests, {"east": capacity(slots=1), "west": capacity(slots=1)})
        self.assertEqual(chosen, {"sync": "east", "render": "west"})
        self.assertEqual(metrics(requests, chosen), {
            "placed": 2, "held": 0, "deadlines_met": 1, "deadlines_missed": 0,
            "late_seconds": 0, "makespan_seconds": 30, "total_seconds": 40,
            "transfer_seconds": 2, "score": 2})
        missed = metrics(requests, {"sync": "west"})
        self.assertEqual((missed["late_seconds"], missed["deadlines_missed"]), (1, 1))
        held = metrics(requests, {})
        self.assertEqual((held["held"], held["deadlines_missed"], held["makespan_seconds"]), (2, 1, None))

    def test_minimum_memory_applies_before_each_start_in_either_order(self):
        for first, last in (("a", "z"), ("z", "a")):
            for memory, placed in ((224, 2), (225, 1)):
                requests = [request(first, west=candidate(min_available_mib=800)),
                            request(last, west=candidate(memory_mib=memory))]
                for wave in solve(requests, {"west": capacity()}):
                    self.assertEqual(len(wave), placed)

    def test_both_plans_respect_cpu_memory_reserve_slots_and_one_way_conflicts(self):
        for overrides in ({"cpu_slots": 2}, {"memory_mib": 769}, {"conflicts": ["peer"]}):
            requests = [request("sync", west=candidate(**overrides)), request("peer", west=candidate())]
            for order in (requests, requests[::-1]):
                for wave in solve(order, {"west": capacity()}):
                    self.assertEqual(len(wave), 1)
        requests = [request("sync", west=candidate(memory_mib=768)), request("peer", west=candidate())]
        for slots in (0, 1, 2):
            for wave in solve(requests, {"west": capacity(slots=slots)}):
                self.assertEqual(len(wave), slots)

    def test_held_or_unknown_host_cannot_receive_work(self):
        request_list = [request("index", east=candidate(), west=candidate())]
        self.assertEqual(solve(request_list, {"west": {"held": ["unavailable"]}}), ({}, {}))

    def test_can_hold_one_job_for_several_others_at_the_same_priority(self):
        requests = [request("a", east=candidate(cpu_slots=2)),
                    request("b", east=candidate()), request("c", east=candidate())]
        chosen, greedy = solve(requests, {"east": capacity()})
        self.assertEqual(greedy, {"a": "east"})
        self.assertEqual(chosen, {"b": "east", "c": "east"})

    def test_good_input_order_protects_against_search_pruning(self):
        # The search encounters the six blockers first. Keeping only promising
        # partial plans can discard the choice that leaves all six out.
        peers = [request(f"peer{i}", east=candidate()) for i in range(10)]
        blockers = [request(f"blocker{i}", east=candidate(conflicts=[r["unit"] for r in peers]))
                    for i in range(6)]
        hosts = {"east": capacity(slots=10, cpu_slots=10, available_mib=2048)}
        chosen, greedy = solve(peers + blockers, hosts)
        self.assertEqual(chosen, {peer["unit"]: "east" for peer in peers})
        self.assertEqual(greedy, chosen)

    def test_largest_wave_is_stable_across_host_and_request_orders(self):
        hosts = {f"h{i}": capacity(slots=7, cpu_slots=7) for i in range(10)}
        requests = [request(f"task{i}", **{h: candidate() for h in hosts}) for i in range(64)]
        first, _ = solve(requests, hosts)
        self.assertEqual(len(first), 64)
        for row in requests:
            row["candidates"] = dict(reversed(row["candidates"].items()))
        second, _ = solve(requests[::-1], dict(reversed(hosts.items())))
        self.assertEqual(first, second)
