import os
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from jobharbour import queue, systemd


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
        queue.request(self.directory, self.config["jobs"], AUDIT, 181, resolve=True)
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
