"""Queue stress and recovery checks.

Run `JOBMARSHAL_STRESS_SCALE=10 python3 -m unittest discover -s tests -p test_stress.py`
for a larger burst, more mixed workloads and longer retention checks. Every test
uses real file locks and durable state in disposable directories, with fake units.
"""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from jobmarshal import history, queue

if __package__:
    from .test_queue import AUDIT, BACKUP, Host
else:
    from test_queue import AUDIT, BACKUP, Host


SCALE = int(os.environ.get("JOBMARSHAL_STRESS_SCALE", "1"))
if not 1 <= SCALE <= 100:
    raise ValueError("JOBMARSHAL_STRESS_SCALE must be between 1 and 100")


def crash_during_start(directory, accepted):
    """Die after the scheduler saves intent, on either side of the launch."""
    class CrashingHost(Host):
        def start(self, unit):
            if accepted:
                (directory / "accepted").write_text(unit)
            os._exit(73)

    queue.tick(directory, queue.policy({"jobs": {BACKUP: {}}}), 100, CrashingHost())


class Stress(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.host = Host()

    def test_clients_and_dispatchers_racing_share_one_attempt(self):
        config = queue.policy({"jobs": {BACKUP: {}}})
        workers = 8
        barrier = threading.Barrier(workers, timeout=15)

        def client(index):
            barrier.wait()
            for _ in range(3 * SCALE):
                if index % 4:
                    queue.request(self.directory, config["jobs"], BACKUP, 100)
                else:
                    queue.tick(self.directory, config, 100, self.host)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(client, range(workers)))
        queue.tick(self.directory, config, 101, self.host)
        self.assertEqual(self.host.starts, [BACKUP])
        self.host.finish(BACKUP)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(lambda _: queue.tick(self.directory, config, 102, self.host), range(workers)))
        for result in results:
            row = result[BACKUP]
            bucket = next(iter(row["daily"].values()))
            self.assertEqual(bucket["requests"], 1)
            self.assertEqual(bucket["coalesced"], 18 * SCALE - 1)
            self.assertEqual(bucket["attempts"], 1)
            self.assertEqual(bucket["succeeded"], 1)
        self.assertEqual(self.host.starts, [BACKUP])

        cursor = merged = 0
        series = {"runs": []}
        while True:
            page = queue.decisions(self.directory, BACKUP, after=cursor, limit=113)
            self.assertFalse(page["gap"])
            merged += sum(e.get("coalesced", False) for e in page["events"])
            history.ingest(series, {"events": page["events"]}, 102)
            if not page["more"]:
                break
            cursor = page["events"][-1]["sequence"]
        self.assertEqual(merged, 18 * SCALE - 1)
        self.assertEqual(len(series["runs"]), 1)
        self.assertEqual(series["runs"][0]["state"], "succeeded")

    def test_process_death_cannot_replay_an_ambiguous_dispatch(self):
        config = queue.policy({"jobs": {BACKUP: {}}})
        for accepted in (False, True):
            with self.subTest(accepted=accepted):
                directory = self.directory / str(accepted)
                queue.request(directory, config["jobs"], BACKUP, 100)
                child = subprocess.run(
                    [sys.executable, "-c",
                     "import sys; from pathlib import Path; sys.path.insert(0, 'tests'); "
                     "from test_stress import crash_during_start; "
                     "crash_during_start(Path(sys.argv[1]), sys.argv[2] == 'True')", str(directory), str(accepted)],
                    cwd=Path(__file__).resolve().parents[1], timeout=15,
                )
                self.assertEqual(child.returncode, 73)
                self.assertEqual((directory / "accepted").exists(), accepted)
                host = Host()
                if accepted:
                    host.finish(BACKUP)
                started = queue.feedback(directory)[-1]
                self.assertEqual((started["state"], started["attempt"]), ("starting", 1))
                for now in (161, 162, 300):
                    row = queue.tick(directory, config, now, host)[BACKUP]
                    self.assertEqual(row["state"], "succeeded" if accepted else "uncertain")
                self.assertEqual(host.starts, [])
                self.assertEqual(next(iter(row["daily"].values()))[row["state"]], 1)

    def test_gap_during_one_long_hold_preserves_original_request(self):
        config = queue.policy({"jobs": {BACKUP: {"min_available_mib": 512, "locks": ["/heavy.lock"]}}})

        def observe(now):
            row = queue.tick(self.directory, config, now, self.host)[BACKUP]
            snapshot = {"host": "worker", "checked_at": now,
                        "jobs": [{"managed": True, "unit": BACKUP, "queue": row}]}
            return history.observe(self.directory, snapshot)[BACKUP]

        queue.request(self.directory, config["jobs"], BACKUP, 100)
        self.host.locked = True
        self.assertEqual(observe(101)["last_7_days"]["outstanding"], 1)
        for now in range(102, 145):
            self.host.free = 1024 if now % 2 else 256
            queue.tick(self.directory, config, now, self.host)
        self.host.free = 1024
        self.host.locked = False
        queue.tick(self.directory, config, 145, self.host)
        self.host.finish(BACKUP)
        result = observe(146)
        self.assertIsNotNone(result["gap_at"])
        cohort = result["last_7_days"]
        self.assertEqual(cohort["requests"], 1)
        self.assertEqual(cohort["succeeded"], 1)
        self.assertEqual(cohort["outstanding"], 0)
        self.assertEqual(cohort["max_first_wait_seconds"], 45)

    def test_high_frequency_rotates_raw_events_without_losing_daily_counts(self):
        config = queue.policy({"jobs": {BACKUP: {}}})
        burst = 16 * SCALE
        for day in range(35):
            for slot in range(burst if day == 34 else 1):
                now = 86400 * day + slot * 30
                queue.request(self.directory, config["jobs"], BACKUP, now)
                queue.tick(self.directory, config, now + 1, self.host)
                self.host.finish(BACKUP, duration=5)
                row = queue.tick(self.directory, config, now + 6, self.host)[BACKUP]
        events = queue.feedback(self.directory, 200)
        self.assertEqual(len(events), 32)
        end = events[-1]["sequence"]
        self.assertEqual([e["sequence"] for e in events], list(range(end - 31, end + 1)))
        self.assertEqual(len(row["daily"]), 31)
        self.assertEqual(len(row["successful_durations"]), 8)
        self.assertEqual(row["totals"]["succeeded"], burst + 34)
        for key in ("requests", "attempts", "first_attempt_successes", "succeeded", "first_wait_seconds"):
            self.assertEqual(row["daily"][max(row["daily"])][key], burst)
            self.assertEqual(sum(bucket[key] for bucket in row["daily"].values()), burst + 30)

        # A daily monitor can miss most transitions while retaining exact totals.
        snapshot = {"host": "worker", "checked_at": 35 * 86400,
                    "jobs": [{"managed": True, "unit": BACKUP, "queue": row}]}
        result = history.observe(self.directory, snapshot)[BACKUP]
        self.assertIsNotNone(result["gap_at"])
        windows = result["daily_windows"]
        self.assertTrue(windows["full_coverage"])
        self.assertEqual(windows["last_7_days"]["requests"], burst + 6)
        self.assertEqual(windows["last_7_days"]["success_fraction"], 1.0)
        self.assertEqual(windows["previous_7_days"]["requests"], 7)

    def test_offline_observer_recovers_paged_decisions_across_processes(self):
        config = queue.policy({"jobs": {BACKUP: {}, AUDIT: {}}})
        start = int(time.time()) - 86400
        operator = self.directory / "operator"

        def snapshot(now, row):
            return {"host": "worker", "checked_at": now,
                    "jobs": [{"managed": True, "unit": BACKUP, "queue": row}]}

        first = queue.request(self.directory, config["jobs"], BACKUP, start)
        history.observe(operator, snapshot(start, first))
        for slot in range(72):
            now = start + slot * 300
            if slot:
                queue.request(self.directory, config["jobs"], BACKUP, now)
            queue.set_paused(self.directory, config["jobs"], AUDIT, slot % 2 == 0, now)
            queue.tick(self.directory, config, now + 1, self.host)
            self.host.finish(BACKUP, duration=5)
            row = queue.tick(self.directory, config, now + 6, self.host)[BACKUP]

        end = row["events"][-1]["sequence"]
        self.assertGreater(end, 256)
        from jobmarshal.trail import search
        timeline = search(self.directory, BACKUP, state="succeeded", limit=3)
        self.assertTrue(timeline["truncated"])
        self.assertEqual(timeline["matched"], 72)
        self.assertEqual(len(timeline["events"]), 3)
        self.assertFalse(timeline["gap"])
        # A new request between inventory and catch-up belongs to the next observation.
        queue.request(self.directory, config["jobs"], BACKUP, now + 300)
        page = json.loads(subprocess.check_output(
            [sys.executable, "-m", "jobmarshal", "--state-dir", str(self.directory), "decisions", BACKUP,
             "--through", str(end), "--limit", "53"], cwd=Path(__file__).resolve().parents[1], timeout=15))
        events = []
        while True:
            self.assertFalse(page["gap"])
            self.assertEqual(page["through"], end)
            self.assertTrue(0 < len(page["events"]) <= 53)
            events.extend(page["events"])
            self.assertLessEqual(len(events), end)
            if not page["more"]:
                break
            page = queue.decisions(self.directory, BACKUP, after=events[-1]["sequence"], through=end, limit=53)
        self.assertEqual({event["unit"] for event in events}, {BACKUP})
        self.assertEqual([event["sequence"] for event in events], list(range(1, end + 1)))

        def read(unit, after, through):
            return queue.decisions(self.directory, unit, after=after, through=through, limit=53)

        def replaced(unit, after, through):
            return {**read(unit, after, through), "log_id": "unrelated"}

        def disconnected(unit, after, through):
            if after > 1:
                raise TimeoutError
            return read(unit, after, through)

        for broken in (replaced, disconnected):
            bad = history.observe(operator, snapshot(now + 6, row), read_decisions=broken)[BACKUP]
            self.assertFalse(bad["full_coverage"])
            self.assertIn("error", bad)

        for _ in range(2):
            report = history.observe(operator, snapshot(now + 6, row), read_decisions=read)[BACKUP]
            self.assertIsNone(report["gap_at"])
            self.assertEqual(report["last_7_days"]["requests"], 72)
            self.assertEqual(report["last_7_days"]["succeeded"], 72)

    def test_unavailable_decision_log_preserves_dispatch_and_reports_a_gap(self):
        (self.directory / "decisions").touch()
        config = queue.policy({"jobs": {BACKUP: {}}})
        start = int(time.time()) - 120
        for slot in range(12):
            now = start + slot * 10
            queue.request(self.directory, config["jobs"], BACKUP, now)
            queue.tick(self.directory, config, now + 1, self.host)
            self.host.finish(BACKUP, duration=5)
            row = queue.tick(self.directory, config, now + 6, self.host)[BACKUP]
        self.assertEqual(self.host.starts, [BACKUP] * 12)
        self.assertEqual(row["totals"]["succeeded"], 12)
        self.assertTrue(row["log_error"])
        page = queue.decisions(self.directory, BACKUP)
        self.assertTrue(page["gap"])
        self.assertEqual(page["events"], queue.feedback(self.directory))

    def test_corrupt_segment_recovers_from_live_tail_and_expired_segments_rotate(self):
        jobs = {BACKUP: {}}
        now = int(time.time())
        for i in range(90):
            queue.set_paused(self.directory, jobs, BACKUP, i % 2 == 0, now + i)
        block, = (self.directory / "decisions").glob("*/*.gz")
        orphan = block.with_name(".decision-interrupted")
        orphan.write_bytes(b"partial")
        block.write_bytes(b"corrupt")
        for i in range(90, 220):
            row = queue.set_paused(self.directory, jobs, BACKUP, i % 2 == 0, now + i)
        self.assertFalse(row.get("log_error"))
        self.assertFalse(orphan.exists())
        page = queue.decisions(self.directory, BACKUP)
        self.assertTrue(page["gap"])
        self.assertLess(page["events"][0]["sequence"], 90)
        self.assertEqual(page["events"][-1]["sequence"], 220)
        self.assertFalse(queue.decisions(self.directory, BACKUP, after=90)["gap"])
        old = now - 31 * 86400
        os.utime(block, (old, old))
        self.assertEqual(len(queue.decisions(self.directory, BACKUP)["events"]), 32)
        queue.set_paused(self.directory, jobs, BACKUP, True, now + 2 * 86400)
        self.assertFalse(block.exists())

    def test_seeded_mixed_demand_respects_capacity_and_drains(self):
        rng = random.Random(9246)
        policies = {}
        for index in range(12):
            name = f"work-{index}.service"
            self.host.data[name] = self.host.data[BACKUP].copy()
            policies[name] = {
                "lane": f"lane-{index % 4}", "memory_mib": 128, "priority": rng.randrange(101),
                "max_attempts": 2, "retry_delay_seconds": 2, "retry_exit_codes": [81],
            }
        config = queue.policy({"max_parallel": 3, "reserve_mib": 128, "jobs": policies})
        for cycle in range(SCALE):
            now = 1000 * cycle + 100
            names = list(policies)
            rng.shuffle(names)
            for name in names:
                queue.request(self.directory, config["jobs"], name, now)
            transient = set(rng.sample(names, 3))
            attempts = Counter()
            running = {}
            self.host.free = 128
            for tick in range(now, now + 100):
                for name, due in list(running.items()):
                    if tick >= due:
                        failed = name in transient and attempts[name] == 1
                        self.host.finish(name, 81 if failed else 0, "exit-code" if failed else "success")
                        del running[name]
                # Model pressure on admission without interrupting existing work.
                self.host.free = 128 if tick == now else rng.choice([384, 512, 640])
                previous = len(self.host.starts)
                rows = queue.tick(self.directory, config, tick, self.host)
                for name in self.host.starts[previous:]:
                    self.assertNotIn(name, running)
                    self.assertLessEqual(128 * (len(running) + 2), self.host.free)
                    running[name] = tick + rng.randint(1, 4)
                    attempts[name] += 1
                self.assertLessEqual(len(running), 3)
                self.assertEqual(len({policies[name]["lane"] for name in running}), len(running))
                if all(row["state"] == "succeeded" for row in rows.values()):
                    break
            else:
                self.fail("queue did not drain within 100 simulated ticks")
            self.assertEqual(attempts, Counter(names) + Counter(transient))
