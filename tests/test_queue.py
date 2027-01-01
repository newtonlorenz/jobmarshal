import json
import os
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from jobmarshal import queue, systemd


BACKUP = "backup.service"
AUDIT = "audit.service"
IMPORT = "import.service"
AUDIT_TIMER = "audit.timer"


class Host:
    def __init__(self):
        self.boot_id = "boot-a"
        self.data = {name: {
            "LoadState": "loaded", "ActiveState": "inactive", "Job": "", "Type": "oneshot",
            "Restart": "no", "RemainAfterExit": "no", "ExecMainStartTimestampMonotonic": "40",
        } for name in (BACKUP, AUDIT, IMPORT)}
        self.starts = []
        self.free = 1024
        self.pressure = 1.0
        self.locked = False
        self.respond = True
        self.schedule = {}

    def monotonic_us(self):
        return max(int(unit.get("ExecMainExitTimestampMonotonic", 0)) for unit in self.data.values())

    def boot(self):
        return self.boot_id

    def units(self, names):
        return {name: self.data[name].copy() for name in names}

    def timers(self):
        return self.schedule

    def resources(self, jobs):
        return {"available_mib": self.free, "memory_full_avg60": self.pressure,
                "disks_mib": {"/data": 900}, "locks": {"/heavy.lock": {"held": self.locked}}}

    def start(self, unit):
        self.starts.append(unit)
        if not self.respond:
            raise subprocess.TimeoutExpired("systemctl", 15)
        self.data[unit]["ActiveState"] = "activating"

    def finish(self, unit, status=0, result="success", code="1", duration=40):
        row = self.data[unit]
        row.update(ActiveState="inactive", Result=result, ExecMainCode=code, ExecMainStatus=str(status))
        start = int(row["ExecMainStartTimestampMonotonic"]) + 10
        row["ExecMainStartTimestampMonotonic"] = str(start)
        row["ExecMainExitTimestampMonotonic"] = str(start + duration * 1_000_000)


class QueueTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.host = Host()
        self.config = queue.policy({
            "age_seconds": 10,
            "jobs": {
                BACKUP: {"priority": 20, "min_available_mib": 512, "max_memory_full_avg60": 5,
                         "min_free_mib": {"/data": 500}, "locks": ["/heavy.lock"], "block_units": [IMPORT]},
                AUDIT: {"priority": 25, "max_attempts": 2, "retry_delay_seconds": 10, "retry_exit_codes": [75]},
            },
            "watch_units": [IMPORT],
        })

    def request(self, unit, now=100):
        return queue.request(self.directory, self.config["jobs"], unit, now)

    def tick(self, now):
        return queue.tick(self.directory, self.config, now, self.host)

    def test_freshness_boost_changes_order_only_when_needed_and_safe(self):
        for boost, proof, locked, age, winner in (
                (0, 460, False, 0, AUDIT), (15, 460, False, 0, BACKUP),
                (15, 600, False, 0, AUDIT), (15, 1001, False, 0, AUDIT),
                (15, 460, True, 0, AUDIT), (15, 460, False, 1200, AUDIT)):
            with self.subTest(boost=boost, proof=proof, locked=locked, age=age):
                self.setUp()
                self.config = queue.policy({"jobs": {
                    BACKUP: {"priority": 50, "freshness_seconds": 600, "freshness_boost": boost,
                             "receipt": {"path": "/missing"}, "locks": ["/heavy.lock"]},
                    AUDIT: {"priority": 60}}})
                self.host.locked = locked
                self.request(BACKUP, 2000)
                self.request(AUDIT, 2000 - age)
                with queue.locked(self.directory) as (path, state):
                    state[BACKUP].update(last_verified_at=proof + 1000, recent_runs=[
                        {"state": "succeeded", "verification": "verified", "duration_seconds": t}
                        for t in (10, 20, 50)])
                    queue.save(path, state)
                plan = dict(queue.admission_order(self.config, state, self.host.data,
                                                  self.host.resources([]), {}, 2000))
                self.assertEqual(plan[winner]["decision"], "eligible")
                self.tick(2000)
                self.assertEqual(self.host.starts, [winner])

    def test_shared_slot_tradeoff_with_real_receipts(self):
        for boost, late, audit_wait in ((0, 170, 0), (15, 0, 50)):
            with self.subTest(boost=boost):
                self.setUp()
                output = self.directory.resolve() / "output"
                self.config = queue.policy({"jobs": {
                    BACKUP: {"priority": 50, "freshness_seconds": 600, "freshness_boost": boost,
                             "receipt": {"path": str(output)}},
                    AUDIT: {"priority": 60}}})

                def finish_backup(now):
                    output.write_text(str(now))
                    os.utime(output, (now, now))
                    self.host.finish(BACKUP, duration=50)
                    return self.tick(now)

                for t in (110, 260, 410):
                    self.request(BACKUP, t)
                    self.tick(t)
                    finish_backup(t + 50)
                self.request(BACKUP, 1000)
                self.request(AUDIT, 1000)
                self.tick(1000)
                now = 1000
                for _ in range(2):
                    if self.host.starts[-1] == BACKUP:
                        now += 50
                        state = finish_backup(now)
                    else:
                        now += 180
                        self.host.finish(AUDIT, duration=180)
                        state = self.tick(now)
                self.assertEqual(now, 1230)
                self.assertEqual(state[BACKUP]["last_run"]["verification"], "verified")
                self.assertEqual(state[BACKUP]["last_run"]["freshness_late_seconds"], late)
                self.assertEqual(state[AUDIT]["state"], "succeeded")
                self.assertEqual(state[AUDIT]["first_wait_seconds"], audit_wait)

    def test_freshness_priority_requires_a_target_and_receipt(self):
        base = {"freshness_seconds": 60, "receipt": {"path": "/out"}, "freshness_boost": 5}
        for change in ({"freshness_seconds": 0}, {"receipt": None}, {"freshness_boost": True},
                       {"freshness_boost": 101}, {"freshness_boost": -1}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                queue.policy({"jobs": {BACKUP: {**base, **change}}})

    def test_long_hold_records_pressure_paging_and_other_active_units(self):
        self.host.data[IMPORT]["ActiveState"] = "active"
        self.request(BACKUP)
        resources = self.host.resources([])
        self.host.resources = lambda jobs: dict(resources)
        resources.update(io_full_avg60=35, swap_out_pages=100)
        self.tick(100)
        resources.update(swap_out_pages=400)
        row = self.tick(160)[BACKUP]
        sample = row["hold_sample"]
        self.assertEqual(sample["swap_out_pages_per_second"], 5)
        self.assertEqual(sample["io_full_avg60"], 35)
        self.assertEqual(sample["active_units"], [IMPORT])
        self.host.data[IMPORT]["ActiveState"] = "inactive"
        self.tick(180)
        self.host.finish(BACKUP)
        self.assertEqual(self.tick(220)[BACKUP]["recent_runs"][-1]["hold_sample"], sample)

    def test_waiting_dispatcher_samples_clock_after_lock(self):
        import fcntl
        from threading import Event

        waiting = Event()
        acquire = fcntl.flock
        def signal(fd, operation):
            if operation == fcntl.LOCK_EX:
                waiting.set()
            return acquire(fd, operation)

        with ThreadPoolExecutor(max_workers=1) as pool:
            with queue.locked(self.directory) as (path, state):
                with patch("fcntl.flock", side_effect=signal), patch("time.time", return_value=99):
                    future = pool.submit(self.tick, None)
                    self.assertTrue(waiting.wait(3))
                    state[BACKUP] = queue.new_request({}, 100)
                    queue.record(BACKUP, state[BACKUP], 100)
                    queue.save(path, state)
            row = future.result(timeout=3)[BACKUP]
            self.assertGreaterEqual(row["started_at"], row["requested_at"])

    def mirror(self):
        path = self.directory.resolve() / "mirror.json"
        spec = {"path": str(path), "producer": "export.service", "result_id": "release-42",
                "max_age_seconds": 30, "max_lag_seconds": 10}
        record = {"schema": "jobmarshal/upstream-v1", "status": "verified",
                  "producer": "export.service", "result_id": "release-42",
                  "completed_at": 70, "observed_at": 96, "lag_seconds": 6}
        self.config = queue.policy({"jobs": {BACKUP: {"upstream_receipt": spec}}})
        return path, spec, record

    def test_upstream_gate_matches_preview_and_live_dispatch(self):
        path, _, record = self.mirror()
        self.request(BACKUP)
        for override, reason in [
            ({"schema": 1}, "upstream result not verified"),
            ({"producer": "other.service"}, "upstream result not verified"),
            ({"result_id": "release-41"}, "upstream result not verified"),
            ({"status": "exit_only"}, "upstream result not verified"),
            ({"unknown": True}, "upstream result not verified"),
            ({"completed_at": 69}, "stale upstream result"),
            ({"observed_at": 101}, "invalid upstream observation"),
            ({"completed_at": 97}, "invalid upstream observation"),
            ({"lag_seconds": True}, "invalid upstream observation"),
            ({"lag_seconds": -1}, "invalid upstream observation"),
            ({"lag_seconds": 7}, "upstream lag exceeds limit"),
            ({"observed_at": 95}, "upstream lag exceeds limit"),
        ]:
            with self.subTest(override=override):
                path.write_text(json.dumps({**record, **override}))
                forecast = dict(queue.admission_order(self.config, {}, self.host.data,
                                self.host.resources([]), {}, 100, simultaneous=True))
                self.assertEqual(forecast[BACKUP]["reasons"], [reason])
                self.assertEqual(self.tick(100)[BACKUP]["reason"], reason)
                self.assertFalse(self.host.starts)
        path.write_text(json.dumps(record))
        self.assertEqual(self.tick(100)[BACKUP]["state"], "starting")
        self.assertEqual(self.host.starts, [BACKUP])

    def test_unsafe_mirror_holds_only_its_consumer(self):
        path, spec, record = self.mirror()
        self.request(BACKUP)
        def held():
            self.assertEqual(self.tick(100)[BACKUP]["reason"], "upstream receipt unavailable")
            self.assertFalse(self.host.starts)

        held()
        raw = json.dumps(record)
        for content in ("{", raw + " " * 65536, '{"lag_seconds":7,' + raw[1:], "[" * 10000):
            path.write_text(content)
            held()
        path.unlink()
        os.mkfifo(path)
        held()
        path.unlink()
        real = path.with_name("real")
        real.mkdir()
        (real / path.name).write_text(raw)
        path.symlink_to(real / path.name)
        held()
        alias = path.with_name("alias")
        alias.symlink_to(real, target_is_directory=True)
        self.config = queue.policy({"jobs": {BACKUP: {"upstream_receipt": {
            **spec, "path": str(alias / path.name)}}, AUDIT: {}}})
        held()
        self.request(AUDIT)
        self.tick(100)
        self.assertEqual(self.host.starts, [AUDIT])

    def test_invalid_mirror_policies_rejected(self):
        _, spec, _ = self.mirror()
        for override in ({"max_age_seconds": False}, {"max_lag_seconds": -1}, {"path": "relative"},
                         {"path": "/tmp/*"}, {"path": "/tmp/../mirror"}, {"result_id": ""},
                         {"producer": "*"}, {"other": 1}):
            with self.subTest(override=override), self.assertRaises(ValueError):
                queue.policy({"jobs": {BACKUP: {"upstream_receipt": {**spec, **override}}}})
        for key in spec:
            with self.subTest(key=key), self.assertRaises(ValueError):
                queue.policy({"jobs": {BACKUP: {"upstream_receipt": {
                    k: v for k, v in spec.items() if k != key}}}})

    def test_linux_pressure_and_swap_are_sampled_independently(self):
        root = self.directory
        (root / "pressure").mkdir()
        (root / "meminfo").write_text("MemTotal: 8192000 kB\nMemAvailable: 4096000 kB\nSwapFree: 204800 kB\n")
        (root / "pressure/io").write_text("some avg60=90.2\nfull avg60=12.3\n")
        (root / "pressure/cpu").write_text("some avg60=32.1\n")
        (root / "pressure/memory").write_text("full avg60=nan\n")
        (root / "vmstat").write_text("pswpin 45\npswpout 66\n")
        stats = systemd.resources([], proc=root)
        self.assertEqual((stats["total_mib"], stats["available_mib"], stats["swap_free_mib"]), (8000, 4000, 200))
        self.assertEqual((stats["io_full_avg60"], stats["cpu_some_avg60"]), (12.3, 32.1))
        self.assertEqual((stats["swap_in_pages"], stats["swap_out_pages"]), (45, 66))
        self.assertIsNone(stats["memory_full_avg60"])

    def test_background_pressure_gates_hold_missing_signals_and_resume(self):
        self.config = queue.policy({"jobs": {BACKUP: {
            "max_io_full_avg60": 10, "max_cpu_some_avg60": 25, "min_swap_free_mib": 100,
        }}})
        self.request(BACKUP)
        samples = self.host.resources([])
        self.host.resources = lambda jobs: samples
        for changes in ({}, {"io_full_avg60": 11, "cpu_some_avg60": 26, "swap_free_mib": 90}):
            samples.update(changes)
            self.assertEqual(self.tick(100)[BACKUP]["reason"], "I/O pressure; CPU pressure; swap headroom")
            self.assertFalse(self.host.starts)
        samples.update(io_full_avg60=10, cpu_some_avg60=25, swap_free_mib=100)
        self.assertEqual(self.tick(110)[BACKUP]["state"], "starting")

    def test_io_pressure_scales_down_and_missing_samples_prevent_growth(self):
        from jobmarshal import capacity
        config = queue.policy({"max_parallel": 6, "adaptive_parallel": {
            "min": 1, "max_memory_full_avg60": 4, "max_io_full_avg60": 10, "max_cpu_some_avg60": 20,
        }})
        saved = {"limit": 4}
        for signals, expected in (({}, 4), ({"cpu_some_avg60": 30}, 2),
                                  ({"io_full_avg60": 20}, 2), ({"io_full_avg60": 2, "cpu_some_avg60": 1}, 5)):
            self.assertEqual(capacity.adjust(config, saved, 0, 900, limited=True, resources=signals)["limit"],
                             expected)
        for key in ("max_io_full_avg60", "max_cpu_some_avg60", "min_swap_free_mib"):
            for value in (True, -1, float("nan")):
                with self.assertRaises(ValueError):
                    queue.policy({"jobs": {BACKUP: {key: value}}})

    def test_pressure_policy_bounds_and_unavailable_load(self):
        for key in ("max_cpu_some_avg60", "max_io_full_avg60"):
            for value in (False, 0, float("inf"), 101):
                with self.assertRaises(ValueError):
                    queue.policy({"adaptive_parallel": {"min": 1, "max_memory_full_avg60": 4, key: value}})
        for value in (-1, True, 31536001):
            with self.assertRaises(ValueError):
                queue.policy({"jobs": {BACKUP: {"freshness_seconds": value}}})
        self.config = queue.policy({"jobs": {BACKUP: {"max_load_per_cpu": 1.5}}})
        self.request(BACKUP)
        samples = {**self.host.resources([]), "cpu_count": 4}
        self.host.resources = lambda jobs: samples
        for load in (None, float("nan"), -1, 7):
            samples["load1"] = load
            self.assertEqual(self.tick(100)[BACKUP]["reason"], "CPU load")
        samples["load1"] = 6
        self.assertEqual(self.tick(101)[BACKUP]["state"], "starting")

    def test_waits_with_reasons_and_starts_when_host_recovers(self):
        self.request(BACKUP)
        self.host.free = 256
        self.host.pressure = 21
        self.host.locked = True
        self.host.data[IMPORT]["Job"] = "1"
        row = self.tick(100)[BACKUP]
        self.assertEqual(row["state"], "queued")
        self.assertEqual(row["reason"],
                         "available memory; memory pressure; lock: /heavy.lock; protected unit: import.service")
        self.host.free = 1024
        self.host.pressure = 1
        self.host.locked = False
        self.host.data[IMPORT]["Job"] = ""
        self.assertEqual(self.tick(120)[BACKUP]["state"], "starting")
        self.assertEqual(self.tick(121)[BACKUP]["state"], "running")
        self.host.finish(BACKUP)
        self.assertEqual(self.tick(130)[BACKUP]["state"], "succeeded")

    def test_reserves_runtime_for_upcoming_urgent_timer_and_learns_from_good_run(self):
        self.config["jobs"][BACKUP]["reserve_before"] = {AUDIT_TIMER: 20}
        self.host.schedule[AUDIT_TIMER] = {"next": 200_000_000}
        self.request(BACKUP)
        self.tick(100)
        self.host.finish(BACKUP, duration=40)
        self.tick(140)
        self.request(BACKUP, now=155)
        row = self.tick(155)[BACKUP]
        self.assertEqual(row["reason"], "time reserved for audit.timer (50s)")
        self.assertEqual(row["last_run"]["duration_seconds"], 40)
        self.assertEqual(self.host.starts, [BACKUP])
        self.host.schedule[AUDIT_TIMER] = {"next": 500_000_000}
        self.tick(210)
        self.assertEqual(self.host.starts, [BACKUP, BACKUP])

    def test_unknown_reservation_holds_only_jobs_that_need_it(self):
        self.config["jobs"][BACKUP]["reserve_before"] = {AUDIT_TIMER: 20}
        self.config["watch_units"].append("an-observation-only-alias.service")
        self.request(BACKUP)
        self.request(AUDIT)
        rows = self.tick(100)
        self.assertIn("protected schedule unavailable: audit.timer", rows[BACKUP]["reason"])
        self.assertEqual(self.host.starts, [AUDIT])

    def test_upgrade_does_not_repeat_old_completion_when_dispatch_metadata_is_added(self):
        self.request(AUDIT)
        self.tick(100)
        self.host.finish(AUDIT)
        self.tick(120)
        with queue.locked(self.directory) as (path, state):
            row = state[AUDIT]
            self.assertEqual(row["state"], "succeeded")
            for event in row["events"]:
                event.pop("first_start", None)
            queue.save(path, state)
        before = queue.feedback(self.directory)
        self.tick(140)
        self.assertEqual(queue.feedback(self.directory), before)
        self.assertEqual(self.host.starts, [AUDIT])
        queue.set_paused(self.directory, self.config["jobs"], AUDIT, True, 141)
        changed = queue.feedback(self.directory)[-1]
        self.assertTrue(changed["paused"])
        self.assertEqual(changed["first_start"], 100)
        self.assertEqual(changed["sequence"], before[-1]["sequence"] + 1)

    def test_feedback_reports_changes_once_with_a_stable_bounded_cursor(self):
        self.request(BACKUP)
        self.host.locked = True
        for now in range(100, 105):
            self.tick(now)
        events = queue.feedback(self.directory)
        self.assertEqual(len(events), 2)
        self.assertIn("lock: /heavy.lock", events[-1]["reason"])
        for now in range(110, 150):
            queue.set_paused(self.directory, self.config["jobs"], BACKUP, now % 2 == 0, now)
        newer = queue.feedback(self.directory)
        self.assertEqual(len(newer), 32)
        self.assertEqual(newer[-1]["sequence"], events[-1]["sequence"] + 40)

    def test_aged_request_goes_first_and_jobs_do_not_overlap(self):
        self.request(BACKUP)
        self.request(AUDIT, now=170)
        rows = self.tick(171)
        self.assertEqual(rows[AUDIT]["reason"], f"queued behind {BACKUP}")
        self.tick(172)
        self.assertEqual(self.host.starts, [BACKUP])
        self.host.finish(BACKUP)
        self.tick(190)
        self.assertEqual(self.host.starts, [BACKUP, AUDIT])

    def test_concurrent_requests_coalesce_without_losing_earliest_request(self):
        self.request(AUDIT)
        with ThreadPoolExecutor(max_workers=8) as pool:
            calls = list(pool.map(lambda now: self.request(AUDIT, now), range(101, 125)))
        self.assertTrue(all(row["requested_at"] == 100 for row in calls))
        self.tick(130)
        self.assertEqual(self.host.starts, [AUDIT])

    def test_retries_only_the_configured_exit_and_has_a_ceiling(self):
        self.request(AUDIT)
        self.tick(100)
        self.host.finish(AUDIT, 75, "exit-code")
        self.assertEqual(self.tick(101)[AUDIT]["retry_at"], 111)
        self.tick(110)
        self.assertEqual(self.host.starts, [AUDIT])
        self.tick(111)
        self.host.finish(AUDIT, 75, "exit-code")
        self.assertEqual(self.tick(112)[AUDIT]["state"], "failed")
        self.assertEqual(self.host.starts, [AUDIT, AUDIT])

    def test_memory_kill_is_not_replayed_as_a_retry(self):
        self.request(AUDIT)
        self.tick(100)
        self.host.finish(AUDIT, 75, "oom-kill", code="2")
        self.assertEqual(self.tick(120)[AUDIT]["state"], "failed")

    def test_unacknowledged_start_can_still_be_reconciled(self):
        self.host.respond = False
        self.request(AUDIT)
        self.assertIn("not acknowledged", self.tick(100)[AUDIT]["reason"])
        self.host.finish(AUDIT)
        self.assertEqual(self.tick(160)[AUDIT]["state"], "succeeded")
        self.assertEqual(self.host.starts, [AUDIT])

    def test_missing_receipt_needs_explicit_resolution(self):
        self.host.respond = False
        self.request(AUDIT)
        self.tick(100)
        self.assertEqual(self.tick(160)[AUDIT]["state"], "uncertain")
        self.assertEqual(self.request(AUDIT, 170)["state"], "uncertain")
        self.tick(180)
        self.assertEqual(self.host.starts, [AUDIT])
        with self.assertRaises(ValueError):
            queue.request(self.directory, self.config["jobs"], AUDIT, 181, resolve=True,
                          expected_resolution="wrong-attempt")
        with queue.locked(self.directory) as (_, rows):
            token = rows[AUDIT]["resolution_id"]
        queue.request(self.directory, self.config["jobs"], AUDIT, 181, resolve=True, expected_resolution=token)
        self.tick(190)
        self.assertEqual(self.host.starts, [AUDIT, AUDIT])

    def test_boot_change_preserves_undispatched_work_and_holds_ambiguous_dispatch(self):
        self.request(BACKUP)
        self.request(AUDIT)
        self.tick(100)
        self.host.boot_id = "boot-b"
        self.host.data[AUDIT]["ActiveState"] = "inactive"
        rows = self.tick(120)
        self.assertEqual(rows[AUDIT]["state"], "uncertain")
        self.assertEqual(rows[BACKUP]["state"], "starting")

    def test_pause_survives_new_requests_and_does_not_interrupt_a_run(self):
        queue.set_paused(self.directory, self.config["jobs"], AUDIT, True)
        self.assertTrue(self.request(AUDIT)["paused"])
        self.assertEqual(self.tick(100)[AUDIT]["state"], "queued")
        self.assertEqual(self.host.starts, [])
        queue.set_paused(self.directory, self.config["jobs"], AUDIT, False)
        self.tick(110)
        queue.set_paused(self.directory, self.config["jobs"], AUDIT, True)
        self.assertEqual(self.tick(111)[AUDIT]["state"], "running")
        self.host.finish(AUDIT)
        self.assertEqual(self.tick(120)[AUDIT]["state"], "succeeded")
        self.assertTrue(self.request(AUDIT, now=121)["paused"])
        self.tick(130)
        self.assertEqual(self.host.starts, [AUDIT])

    def test_report_lists_unmanaged_units_without_starting_them(self):
        self.host.data[IMPORT]["NRestarts"] = "4"
        snapshot = queue.report(self.directory, self.config, 100, self.host)
        self.assertEqual(snapshot["units"][IMPORT]["NRestarts"], "4")
        self.assertEqual(self.host.starts, [])

    def test_policy_rejects_non_oneshot_runtime_and_invalid_options(self):
        self.request(AUDIT)
        self.host.data[AUDIT]["Type"] = "simple"
        self.assertIn("oneshot", self.tick(100)[AUDIT]["reason"])
        with self.assertRaises(ValueError):
            queue.policy({"jobs": {AUDIT: {"prioritty": 10}}})
        with self.assertRaises(ValueError):
            queue.request(self.directory, self.config["jobs"], IMPORT, 100)


    def test_independent_lanes_reserve_memory_during_the_same_tick(self):
        for free, starts in ((1100, [AUDIT, BACKUP]), (999, [AUDIT])):
            with self.subTest(free=free), tempfile.TemporaryDirectory() as work:
                self.directory = Path(work)
                self.host = Host()
                self.host.free = free
                self.config = queue.policy({"max_parallel": 2, "reserve_mib": 100, "jobs": {
                    BACKUP: {"lane": "io", "memory_mib": 500}, AUDIT: {"lane": "compute", "memory_mib": 400}}})
                self.request(BACKUP)
                self.request(AUDIT)
                self.tick(100)
                self.assertEqual(self.host.starts, starts)

    def test_parallelism_respects_lane_lock_and_reverse_exclusion(self):
        for extra in ({"lane": "a"}, {"lane": "b", "locks": ["/heavy.lock"]},
                      {"lane": "b", "block_units": [BACKUP]}):
            with self.subTest(extra=extra), tempfile.TemporaryDirectory() as work:
                self.directory = Path(work)
                self.host = Host()
                self.config = queue.policy({"max_parallel": 2, "jobs": {
                    BACKUP: {"lane": "a", "locks": ["/heavy.lock"]}, AUDIT: extra}})
                self.request(AUDIT)
                self.request(BACKUP)
                self.tick(100)
                self.assertEqual(self.host.starts, [AUDIT])

    def test_protected_request_survives_timer_rollover_and_priority_ageing(self):
        for trigger in ("jobmarshal-request@", "jobharbour-request@", ""):
            with self.subTest(trigger=trigger), tempfile.TemporaryDirectory() as work:
                self.directory = Path(work)
                self.host = Host()
                self.host.schedule[AUDIT_TIMER] = {"next": 120000000000, "activates": trigger + AUDIT}
                self.config = queue.policy({"jobs": {
                    BACKUP: {"priority": 1, "reserve_before": {AUDIT_TIMER: 3600}},
                    AUDIT: {"priority": 10}}})
                self.request(BACKUP, 10)
                snapshot = queue.report(self.directory, self.config, 10000, self.host)
                simultaneous = dict(queue.admission_order(
                    self.config, snapshot["jobs"], snapshot["units"], snapshot["resources"],
                    self.host.schedule, 10000, simultaneous=True))
                self.assertEqual(simultaneous[AUDIT]["decision"], "eligible")
                self.assertEqual(simultaneous[BACKUP]["decision"], "hold")
                self.assertNotIn(AUDIT, snapshot["jobs"])
                self.request(AUDIT, 10000)
                self.assertIn("protected request", self.tick(10000)[BACKUP]["reason"])
                self.assertEqual(self.host.starts, [AUDIT])
                self.host.finish(AUDIT)
                self.tick(10060)
                self.assertEqual(self.host.starts, [AUDIT, BACKUP])

    def test_single_handover_uses_real_backlog_and_ignores_unrelated_shadow_lane(self):
        from jobmarshal import inventory
        config = queue.policy({"max_parallel": 2, "jobs": {AUDIT: {"priority": 95}},
                               "shadow_jobs": {BACKUP: {"locks": ["/heavy.lock"]}, IMPORT: {}}})
        self.host.data[IMPORT]["ActiveState"] = "activating"
        items = [{"unit": BACKUP, "managed": False}]
        data = {"jobs": {}, "units": self.host.data, "resources": self.host.resources([])}

        def trial():
            inventory.apply_predictions(config, items, data, {}, 100)
            return items[0]["shadow"]["single_handover"]

        self.assertEqual(trial()["decision"], "eligible")
        self.assertEqual(items[0]["shadow"]["decision"], "hold")
        self.assertEqual(data["jobs"], {})
        data["jobs"][AUDIT] = {"state": "queued", "requested_at": 10}
        self.assertEqual(trial()["reasons"], ["lane occupied: default"])
        self.assertNotIn(BACKUP, data["jobs"])
        data["jobs"].clear()
        data["resources"]["locks"]["/heavy.lock"]["held"] = True
        self.assertEqual(trial()["reasons"], ["lock: /heavy.lock"])
        config["shadow_jobs"][BACKUP]["depends_on"] = {IMPORT: 300}
        self.assertEqual(trial()["reasons"], ["dependency outside managed catalogue"])
        self.assertEqual(self.host.starts, [])

    def test_simultaneous_preview_reserves_lanes_and_cpu_without_dispatch(self):
        from jobmarshal import inventory
        config = queue.policy({"max_parallel": 3, "shadow_jobs": {
            AUDIT: {"lane": "backup", "priority": 90, "cpu_slots": 2},
            IMPORT: {"lane": "other", "cpu_slots": 1}, BACKUP: {"lane": "backup"}}})
        items = [{"unit": name, "managed": False} for name in config["shadow_jobs"]]
        data = {"jobs": {}, "units": self.host.data, "resources": {**self.host.resources([]), "cpu_count": 2}}
        inventory.apply_predictions(config, items, data, {}, 100)
        by_name = {item["unit"]: item["shadow"]["simultaneous"] for item in items}
        self.assertEqual(by_name[AUDIT]["decision"], "eligible")
        self.assertIn("CPU slot limit", by_name[IMPORT]["reasons"])
        self.assertIn("lane occupied: backup", by_name[BACKUP]["reasons"])
        self.assertEqual(self.host.starts, [])

    def test_recurring_interval_starts_after_completion_and_survives_pause(self):
        self.config = queue.policy({"jobs": {BACKUP: {"after_completion_seconds": 120}}})
        self.request(BACKUP)
        self.tick(100)
        self.tick(1000)
        self.host.finish(BACKUP)
        self.tick(1100)
        self.tick(1219)
        queue.set_paused(self.directory, self.config["jobs"], BACKUP, True, 1220)
        self.assertEqual(self.tick(1221)[BACKUP]["state"], "queued")
        self.assertEqual(self.host.starts, [BACKUP])
        queue.set_paused(self.directory, self.config["jobs"], BACKUP, False, 1222)
        self.tick(1223)
        self.assertEqual(self.host.starts, [BACKUP, BACKUP])

    def test_recurrence_can_track_actual_exit_across_late_poll(self):
        self.config = queue.policy({"jobs": {BACKUP: {"after_completion_seconds": 60, "use_exit_clock": True}}})
        self.request(BACKUP)
        self.tick(100)
        self.host.finish(BACKUP, duration=5)
        exit_time = int(self.host.data[BACKUP]["ExecMainExitTimestampMonotonic"])
        self.host.monotonic_us = lambda: exit_time + 40_000_000
        self.tick(145)
        self.host.monotonic_us = lambda: exit_time + 59_999_999
        self.tick(9999)
        self.assertEqual(self.host.starts, [BACKUP])
        self.host.monotonic_us = lambda: exit_time + 60_000_000
        self.tick(165)
        self.assertEqual(self.host.starts, [BACKUP, BACKUP])

    def test_start_relative_cadence_uses_actual_start_not_late_exit_poll(self):
        self.config = queue.policy({"jobs": {BACKUP: {"after_start_seconds": 60}}})
        self.assertEqual(self.tick(100), {})  # A manual seed is required.
        self.request(BACKUP)
        self.tick(100)
        self.host.finish(BACKUP, duration=20)
        start = int(self.host.data[BACKUP]["ExecMainStartTimestampMonotonic"])
        self.host.monotonic_us = lambda: start + 40_000_000
        row = self.tick(150)[BACKUP]
        self.assertEqual(row["last_run"]["started_at"], 110)
        self.host.monotonic_us = lambda: start + 59_999_999
        self.tick(9999)  # A wall-clock jump cannot advance the start interval.
        self.assertEqual(self.host.starts, [BACKUP])
        self.host.monotonic_us = lambda: start + 60_000_000
        self.tick(170)
        self.assertEqual(self.host.starts, [BACKUP, BACKUP])

    def test_overrun_missed_ticks_and_pause_collapse_to_one_start(self):
        self.config = queue.policy({"jobs": {BACKUP: {"after_start_seconds": 60, "boot_delay_seconds": 10}}})
        self.host.monotonic_us = lambda: 9_999_999
        self.tick(99)
        self.assertFalse(self.host.starts)
        self.host.monotonic_us = lambda: 10_000_000
        self.tick(100)
        self.host.monotonic_us = lambda: 500_000_000
        self.assertEqual(self.tick(590)[BACKUP]["state"], "running")
        self.host.finish(BACKUP, duration=490)
        self.tick(591)
        queue.set_paused(self.directory, self.config["jobs"], BACKUP, True, 592)
        self.assertEqual(self.tick(592)[BACKUP]["state"], "queued")
        self.assertEqual(self.tick(999)[BACKUP]["requested_at"], 592)
        self.assertEqual(self.host.starts, [BACKUP])
        queue.set_paused(self.directory, self.config["jobs"], BACKUP, False, 1000)
        self.tick(1000)
        self.host.boot_id = "boot-b"
        self.host.monotonic_us = lambda: 20_000_000
        self.assertEqual(self.tick(1020)[BACKUP]["state"], "uncertain")
        self.tick(2000)
        self.assertEqual(self.host.starts, [BACKUP, BACKUP])

    def test_first_delay_survives_dispatcher_restart_and_rearms_after_reboot(self):
        settings = {"jobs": {BACKUP: {"after_completion_seconds": 120, "first_delay_seconds": 10}}}
        self.config = queue.policy(settings)
        self.host.monotonic_us = lambda: 300_000_000
        self.tick(1000)
        self.config = queue.policy(settings)
        self.host.monotonic_us = lambda: 310_000_000
        self.tick(1010)
        self.host.finish(BACKUP)
        self.tick(1050)
        self.tick(1060)
        self.assertEqual(self.host.starts, [BACKUP])
        self.host.boot_id = "boot-b"
        self.host.monotonic_us = lambda: 100_000_000
        self.tick(2000)
        self.assertEqual(self.host.starts, [BACKUP])
        self.host.monotonic_us = lambda: 110_000_000
        self.tick(2010)
        self.assertEqual(self.host.starts, [BACKUP, BACKUP])

    def test_late_policy_is_observable_and_does_not_override_other_guards(self):
        job = {"max_queue_seconds": 10, "late_policy": "hold", "min_available_mib": 512}
        self.config = queue.policy({"jobs": {BACKUP: job}})
        self.request(BACKUP)
        self.host.free = 128
        self.assertNotIn("queue_deadline_at", self.tick(110)[BACKUP])
        self.assertIn("queue deadline exceeded", self.tick(111)[BACKUP]["reason"])
        self.host.free = 1024
        self.assertEqual(self.tick(109)[BACKUP]["state"], "queued")  # Clock correction cannot clear a hold.
        self.host.free = 128
        self.config = queue.policy({"jobs": {BACKUP: {**job, "late_policy": "run"}}})
        self.tick(112)
        self.assertFalse(self.host.starts)
        self.host.free = 1024
        row = self.tick(120)[BACKUP]
        self.assertEqual(self.host.starts, [BACKUP])
        self.assertEqual(row["events"][-1]["queue_deadline_at"], 110)
        self.assertEqual(next(iter(row["daily"].values()))["queue_deadline_misses"], 1)

    def test_invalid_recurrence_and_deadline_policies(self):
        for bad in ({"after_start_seconds": True}, {"after_start_seconds": -1},
                    {"after_start_seconds": 5, "after_completion_seconds": 2},
                    {"after_start_seconds": 2, "first_delay_seconds": 0, "boot_delay_seconds": 1},
                    {"first_delay_seconds": 0}, {"late_policy": "hold"},
                    {"late_policy": "force"}, {"max_queue_seconds": -5}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                queue.policy({"jobs": {BACKUP: bad}})

    def test_dependency_requires_fresh_success_and_cycles_are_invalid(self):
        with self.assertRaises(ValueError):
            queue.policy({"jobs": {AUDIT: {"depends_on": {BACKUP: 10}}, BACKUP: {"depends_on": {AUDIT: 10}}}})
        self.config = queue.policy({"jobs": {AUDIT: {"depends_on": {BACKUP: 10}}, BACKUP: {}}})
        self.request(AUDIT)
        self.tick(100)
        self.assertEqual(self.host.starts, [])
        self.request(BACKUP)
        self.tick(105)
        self.host.finish(BACKUP)
        self.tick(108)
        self.assertEqual(self.host.starts, [BACKUP, AUDIT])
        self.host.finish(AUDIT)
        self.tick(112)
        self.request(AUDIT, 130)
        self.assertIn("needs recent success", self.tick(130)[AUDIT]["reason"])

    def test_removing_an_inflight_policy_drains_then_quarantines_without_replay(self):
        self.request(AUDIT)
        self.tick(100)
        self.config = queue.policy({"jobs": {BACKUP: {}}})
        self.request(BACKUP, 110)
        self.assertIn("removed service", self.tick(200)[BACKUP]["reason"])
        from jobmarshal import inventory
        item = {"unit": BACKUP, "managed": True}
        snapshot = queue.report(self.directory, self.config, 200, self.host)
        inventory.apply_predictions(self.config, [item], snapshot, {}, 200)
        self.assertEqual(item["shadow"]["decision"], "hold")
        self.assertIn("waiting for removed service to settle", item["shadow"]["reasons"])
        self.assertEqual(self.host.starts, [AUDIT])
        self.host.finish(AUDIT)
        self.assertEqual(self.tick(210)[AUDIT]["state"], "uncertain")
        self.assertEqual(self.host.starts, [AUDIT, BACKUP])

    def test_dependency_age_uses_exit_time_not_when_the_dispatcher_returns(self):
        for elapsed in (59, 61, None):
            with self.subTest(elapsed=elapsed), tempfile.TemporaryDirectory() as work:
                self.directory = Path(work)
                self.host = Host()
                self.config = queue.policy({"jobs": {AUDIT: {"depends_on": {BACKUP: 60}}, BACKUP: {}}})
                self.request(BACKUP)
                self.request(AUDIT)
                self.tick(100)
                self.host.finish(BACKUP, duration=2)
                finished = self.host.monotonic_us()
                if elapsed is None:
                    self.host.data[BACKUP].pop("ExecMainExitTimestampMonotonic")
                self.host.monotonic_us = lambda: finished + (elapsed or 0) * 1_000_000
                row = self.tick(102 + (elapsed or 0))[AUDIT]
                self.assertEqual(row["state"], "starting" if elapsed == 59 else "queued")

    def test_reservation_cycle_detected_even_when_timer_targets_are_aliases(self):
        # Static validation cannot infer an alias from a timer's filename.
        alias = queue.policy({"jobs": {BACKUP: {"reserve_before": {AUDIT_TIMER: 10}},
                                       AUDIT: {"depends_on": {BACKUP: 30}}}})
        forecast = dict(queue.admission_order(alias, {}, self.host.data, self.host.resources([]),
                        {AUDIT_TIMER: {"next": 1000000000, "activates": IMPORT}}, 100, simultaneous=True))
        self.assertEqual(forecast[BACKUP]["decision"], "eligible")
        self.config = queue.policy({"jobs": {BACKUP: {"reserve_before": {"other.timer": 10}},
                                            AUDIT: {"depends_on": {BACKUP: 30}}, IMPORT: {}}})
        self.host.schedule["other.timer"] = {"next": 1000000000, "activates": "jobmarshal-request@" + AUDIT}
        for name in (AUDIT, BACKUP, IMPORT):
            self.request(name)
        rows = self.tick(100)
        self.assertIn("cyclic", rows[BACKUP]["reason"])
        self.assertEqual(self.host.starts, [IMPORT])

    def test_global_memory_reserve_and_peer_headroom_apply_together(self):
        self.config = queue.policy({"reserve_mib": 1600, "jobs": {BACKUP: {}}})
        self.request(BACKUP)
        self.assertIn("predicted memory", self.tick(100)[BACKUP]["reason"])
        self.config = queue.policy({"max_parallel": 2, "jobs": {
            AUDIT: {"priority": 90, "lane": "io", "memory_mib": 800},
            BACKUP: {"lane": "db", "memory_mib": 100, "min_available_mib": 750}}})
        self.request(AUDIT)
        self.assertIn("after reservations", self.tick(101)[BACKUP]["reason"])
        self.assertEqual(self.host.starts, [AUDIT])

    def test_oversized_memory_sample_expires_but_the_configured_floor_remains(self):
        self.config = queue.policy({"jobs": {BACKUP: {"memory_mib": 128}}})
        self.request(BACKUP)
        self.tick(100)
        self.host.data[BACKUP]["MemoryPeak"] = str(900 * 1048576)
        self.host.finish(BACKUP, result="oom-kill")
        self.tick(140)
        self.request(BACKUP, 150)
        self.assertIn("predicted memory", self.tick(150)[BACKUP]["reason"])
        self.host.free = 127
        self.assertIn("predicted memory", self.tick(86550)[BACKUP]["reason"])
        self.host.free = 1024
        self.config = queue.policy({"max_parallel": 2, "jobs": {
            BACKUP: {"memory_mib": 128}, AUDIT: {"lane": "io", "memory_mib": 256}}})
        self.request(AUDIT, 86551)
        snapshot = queue.report(self.directory, self.config, 86551, self.host)
        plan = dict(queue.admission_order(self.config, snapshot["jobs"], snapshot["units"],
                                         snapshot["resources"], {}, 86551, simultaneous=True))
        self.assertEqual(plan[BACKUP]["decision"], "eligible")
        self.assertEqual(plan[AUDIT]["decision"], "hold")
        self.assertEqual(self.tick(86551)[BACKUP]["state"], "starting")
        self.assertEqual(self.host.starts, [BACKUP, BACKUP])

    def test_shadow_policy_cannot_dispatch_or_interfere_with_live_queue(self):
        self.config = queue.policy({"jobs": {AUDIT: {}}, "shadow_jobs": {BACKUP: {"priority": 100}}})
        with self.assertRaises(ValueError):
            self.request(BACKUP)
        self.host.data[BACKUP]["ActiveState"] = "activating"
        self.request(AUDIT)
        self.tick(120)
        self.assertEqual(self.host.starts, [AUDIT])

    def test_learned_peak_batch_and_frequent_job_counters(self):
        self.config = queue.policy({"jobs": {BACKUP: {"memory_mib": 50,
                                    "batch": {"min": 10, "max": 15, "target_seconds": 60}}}})
        for n in range(12):
            t = 100 + 50 * n
            self.request(BACKUP, t)
            self.tick(t)
            self.host.data[BACKUP]["MemoryPeak"] = str(500 * 1048576)
            self.host.finish(BACKUP)
            row = self.tick(t + 40)[BACKUP]
        self.assertEqual(row["batch_size"], 15)
        self.assertEqual(row["daily"]["1970-01-01"]["first_attempt_successes"], 12)
        self.assertEqual(len(row["events"]), 32)
        self.host.free = 624
        self.request(BACKUP, 900)
        self.assertIn("predicted memory", self.tick(900)[BACKUP]["reason"])
        self.host.free = 800
        self.tick(920)
        self.host.finish(BACKUP, result="timeout")
        self.assertEqual(self.tick(980)[BACKUP]["batch_size"], 10)


class SystemdTests(unittest.TestCase):
    def test_lock_holder_can_read_a_directory_flock(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            st = path.stat()
            identity = f"{os.major(st.st_dev):x}:{os.minor(st.st_dev):x}:{st.st_ino}"
            with patch.object(Path, "read_text", return_value=f"1: FLOCK ADVISORY WRITE 8 {identity} 0 EOF"):
                self.assertEqual(systemd.lock_holder(path), {"held": True, "pid": 8, "type": "FLOCK"})

    def test_lock_match_uses_inode_and_device_and_ignores_waiters(self):
        with tempfile.NamedTemporaryFile() as lock:
            file = Path(lock.name)
            st = file.stat()
            identity = f"{os.major(st.st_dev):x}:{os.minor(st.st_dev):x}:{st.st_ino}"
            records = f"1: -> FLOCK ADVISORY WRITE 7 {identity} 0 EOF\n"
            with patch.object(Path, "read_text", return_value=records):
                self.assertEqual(systemd.lock_holder(file), {"held": False})
            with patch.object(Path, "read_text", return_value=records + f"1: FLOCK ADVISORY WRITE 8 {identity} 0 EOF"):
                self.assertEqual(systemd.lock_holder(file), {"held": True, "pid": 8, "type": "FLOCK"})

    def test_systemd_parser_keeps_queued_jobs_and_unit_boundaries(self):
        response = f"Id={BACKUP}\nActiveState=inactive\nJob=3\n\nId={AUDIT}\nActiveState=inactive\nJob=\n"
        with patch.object(systemd, "systemctl", return_value=response):
            rows = systemd.units({BACKUP, AUDIT})
        self.assertTrue(systemd.busy(rows[BACKUP]))
        self.assertFalse(systemd.busy(rows[AUDIT]))


if __name__ == "__main__":
    unittest.main()
