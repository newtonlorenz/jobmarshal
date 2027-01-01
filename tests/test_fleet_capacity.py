"""Remote inventory budgets must protect local demand regardless of placement order."""

import copy
import unittest

from jobmarshal import queue
from jobmarshal.fleet_capacity import capacity, conflicts, demand, reservations

NOW = 1000


def service(name="render", **policy):
    return {"unit": name + ".service", "policy": {**queue.JOB_DEFAULTS, "memory_mib": 512, "lane": name, **policy},
            "managed": True, "systemd": {"ActiveState": "inactive"}, "queue": {},
            "timers": [], "state": "idle", "shadow": {"decision": "eligible"}}


def inventory(*jobs):
    return {"checked_at": NOW, "jobs": list(jobs), "max_parallel": 3, "max_parallel_ceiling": 8, "reserve_mib": 512,
            "resources": {"available_mib": 2048, "total_mib": 4096, "cpu_count": 4}}


class HostBudget(unittest.TestCase):
    def test_existing_commitments_are_counted_once_even_while_starting(self):
        heavy = service(cpu_slots=2)
        heavy["queue"].update(state="running", recent_peaks=[800])
        heavy["systemd"].update(ActiveState="active", MemoryCurrent=str(300 * 1024**2))
        starting = service("compile")
        starting["queue"].update(state="starting")
        snapshot = inventory(heavy, starting, service("new"))
        original = copy.deepcopy(snapshot)
        result = capacity(snapshot, NOW)
        self.assertEqual(result["held"], [])
        self.assertEqual(result["slots"], 1)
        self.assertEqual(result["cpu_slots"], 1)
        self.assertEqual(result["pending_mib"], (1000 - 300) + 512)
        self.assertEqual(result["available_mib"], 836)
        self.assertEqual(result["reserve_mib"], 512)
        self.assertEqual(snapshot, original)

    def test_systemd_start_and_untracked_active_units_consume_slots(self):
        submitted, busy = service(), service("index")
        submitted["systemd"].update(Job="100")
        busy["systemd"].update(ActiveState="activating", MemoryCurrent=str(700 * 1024**2))
        result = capacity(inventory(submitted, busy), NOW)
        self.assertEqual(result["slots"], 1)
        self.assertEqual(result["pending_mib"], 512)

    def test_queued_or_unresolved_local_work_protects_the_host(self):
        for state in ("queued", "uncertain", "retry_wait", "unrecognised"):
            with self.subTest(state=state):
                job = service()
                job["queue"].update(state=state, paused=True, retry_at=NOW + 100)
                self.assertIn("outstanding local request", capacity(inventory(job), NOW)["held"])
        job.update(managed=False, queue={"state": "running"})
        self.assertIn("removed service still in flight", capacity(inventory(job), NOW)["held"])
        job.update(state="running", queue={})
        self.assertEqual(capacity(inventory(job), NOW)["held"], [])

    def test_local_timer_becoming_due_during_collection_protects_the_host(self):
        job = service()
        job["timers"].append({"unit": "render.timer", "active": "active", "next": (NOW + 5) * 10**6})
        snapshot = inventory(job)
        self.assertEqual(capacity(snapshot, NOW)["held"], [])
        self.assertIn("local timer already due", capacity(snapshot, NOW + 5)["held"])

    def test_exhausted_budget_and_adaptive_limit_are_hard_holds(self):
        job = service(cpu_slots=4, memory_mib=1536)
        job["queue"]["state"] = "starting"
        snapshot = inventory(job)
        snapshot["max_parallel"] = 1
        self.assertCountEqual(capacity(snapshot, NOW)["held"], [
            "no free CPU slots", "no free dispatcher slots", "no spare memory after reservations"])

    def test_absent_or_inconsistent_measurements_never_create_capacity(self):
        job = service(memory_mib=0)
        job["queue"]["state"] = "running"
        for snapshot in (inventory(job), {**inventory(), "max_parallel": True}, {**inventory(), "reserve_mib": -1},
                         {**inventory(), "resources": {"available_mib": 300, "cpu_count": False}},
                         {**inventory(), "resources": {"available_mib": 300, "cpu_count": 4, "total_mib": 100}},
                         {**inventory(), "resources": {"cpu_count": 3}}, {}, None):
            with self.subTest(snapshot=snapshot):
                result = capacity(snapshot, NOW)
                self.assertTrue(result["held"])
                self.assertEqual(result["slots"], 0)

    def test_demand_charges_at_least_one_cpu_and_requires_known_memory(self):
        job = service(memory_mib=0, min_available_mib=1024)
        with self.assertRaises(ValueError):
            demand(job)
        job["shadow"]["predicted_mib"] = 512
        self.assertEqual(demand(job), {"memory_mib": 512, "cpu_slots": 1, "min_available_mib": 1024})
        job["policy"].update(memory_mib=768)
        self.assertEqual(demand(job)["memory_mib"], 768)
        for broken in ({"shadow": {"predicted_mib": True}}, {"shadow": None},
                       {"queue": {"recent_peaks": [None]}}):
            with self.subTest(broken=broken), self.assertRaises(ValueError):
                demand({**job, **broken})

    def test_pair_conflicts_are_symmetric_including_aliased_timer_targets(self):
        peer = service("index", locks=["/shared"])
        peer["timers"] = [{"unit": "other.timer", "target": "jobmarshal-request@index.service"}]
        self.assertFalse(conflicts(service(), peer))
        for policy in ({"lane": "index"}, {"locks": ["/shared"]}, {"block_units": ["index.service"]},
                       {"depends_on": {"index.service": 300}}, {"reserve_before": {"index.timer": 10}},
                       {"reserve_before": {"other.timer": 10}}):
            with self.subTest(policy=policy):
                self.assertTrue(conflicts(service(**policy), peer))
                self.assertTrue(conflicts(peer, service(**policy)))

    def test_protected_timer_window_covers_transfer_and_recent_duration(self):
        job = service(reserve_before={"daily.timer": 10})
        peer = service("daily")
        snapshot = inventory(job, peer)
        self.assertTrue(reservations(job, snapshot, NOW, 20))
        peer["timers"] = [{"unit": "daily.timer", "next": (NOW + 40) * 10**6}]
        self.assertEqual(reservations(job, snapshot, NOW, 20), [])
        self.assertTrue(reservations(job, snapshot, NOW, 40))
        self.assertTrue(reservations(job, snapshot, NOW + 20, 20))
        job["queue"]["successful_durations"] = [32]
        self.assertTrue(reservations(job, snapshot, NOW, 20))
