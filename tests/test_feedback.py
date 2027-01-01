"""Recovery from uncertain work, adaptive limits, policy trials, advice and incidents."""

import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from jobmarshal.__main__ import main
from jobmarshal import advise, capacity, evidence, incident, queue, trials

if __package__:
    from .test_queue import AUDIT, BACKUP, IMPORT, Host
else:
    from test_queue import AUDIT, BACKUP, IMPORT, Host


def result(at, *, state="succeeded", wait=0, attempts=1, duration=10, **fields):
    return {"requested_at": at, "finished_at": at + wait + (duration or 0), "state": state, "attempts": attempts,
            "wait_seconds": wait, "duration_seconds": duration, **fields}


class Case(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.host = Host()

    def policy(self, **job):
        return queue.policy({"jobs": {BACKUP: job}})

    def tick(self, config, now):
        return queue.tick(self.directory, config, now, self.host)

    def request(self, config, now, unit=BACKUP):
        return queue.request(self.directory, config["jobs"], unit, now)

    def seed(self, runs, unit=BACKUP, **row):
        with queue.locked(self.directory) as (path, state):
            state[unit] = {"state": "succeeded", "requested_at": runs[-1]["requested_at"], "attempts": 1,
                           "finished_at": runs[-1]["finished_at"], "recent_runs": runs, **row}
            queue.save(path, state)


class Recovery(Case):
    def interrupted(self, config):
        """A reboot during the run leaves no way to know whether it finished."""
        self.request(config, 100)
        self.tick(config, 101)
        self.host.boot_id = "boot-b"
        self.host.data[BACKUP].update(ActiveState="inactive", ExecMainStartTimestampMonotonic="0")
        row = self.tick(config, 200)[BACKUP]
        self.assertEqual(row["state"], "uncertain")
        self.assertEqual(row["recent_runs"][-1]["classification"], "interrupted")

    def test_repeatable_job_resumes_at_its_next_request_after_a_reboot(self):
        config = self.policy(supersede_uncertain=True)
        self.interrupted(config)
        self.assertEqual(self.tick(config, 250)[BACKUP]["state"], "uncertain")
        self.assertEqual(self.host.starts, [BACKUP])
        row = self.request(config, 300)
        self.assertEqual((row["state"], row["requested_at"]), ("queued", 300))
        self.assertEqual(sum(day.get("superseded_uncertain", 0) for day in row["daily"].values()), 1)
        self.tick(config, 301)
        self.assertEqual(self.host.starts, [BACKUP, BACKUP])

    def test_request_joined_to_an_attempt_lost_in_a_reboot_still_runs_once(self):
        for allowed, starts in ((True, 2), (False, 1)):
            with self.subTest(allowed=allowed):
                self.setUp()
                config = self.policy(supersede_uncertain=allowed)
                self.request(config, 100)
                self.tick(config, 101)
                self.host.boot_id = "boot-b"
                self.host.data[BACKUP].update(ActiveState="inactive", ExecMainStartTimestampMonotonic="0")
                self.request(config, 190)
                row = self.tick(config, 200)[BACKUP]
                self.assertEqual(row["recent_runs"][-1]["classification"], "interrupted")
                self.tick(config, 215)
                self.assertEqual(len(self.host.starts), starts)

    def test_a_recovered_request_is_not_already_past_its_queue_deadline(self):
        config = self.policy(supersede_uncertain=True, late_policy="hold", max_queue_seconds=600)
        self.request(config, 100)
        self.tick(config, 101)
        self.request(config, 150)
        self.host.boot_id = "boot-b"
        self.host.data[BACKUP].update(ActiveState="inactive", ExecMainStartTimestampMonotonic="0")
        self.assertEqual(self.tick(config, 2000)[BACKUP]["state"], "starting")
        self.assertEqual(len(self.host.starts), 2)

    def test_a_request_joined_to_an_unconfirmed_start_still_runs_once(self):
        config = self.policy(supersede_uncertain=True)
        self.request(config, 100)
        self.tick(config, 101)
        self.host.data[BACKUP].update(ActiveState="inactive", ExecMainStartTimestampMonotonic="0")
        self.request(config, 120)
        self.tick(config, 170)
        self.assertEqual(len(self.host.starts), 2)

    def test_an_operator_resolution_is_not_counted_as_automatic(self):
        config = self.policy(supersede_uncertain=True)
        self.interrupted(config)
        row = queue.request(self.directory, config["jobs"], BACKUP, 300, resolve=True)
        self.assertFalse(any("superseded_uncertain" in day for day in row["daily"].values()))

    def test_default_still_waits_for_an_operator(self):
        config = self.policy()
        self.interrupted(config)
        self.assertEqual(self.request(config, 300)["state"], "uncertain")
        self.tick(config, 301)
        self.assertEqual(self.host.starts, [BACKUP])

    def test_superseding_never_overlaps_a_service_that_is_still_running(self):
        config = self.policy(supersede_uncertain=True)
        self.interrupted(config)
        self.host.data[BACKUP]["ActiveState"] = "activating"
        self.request(config, 300)
        self.tick(config, 301)
        self.assertEqual(self.host.starts, [BACKUP])

    def test_recurring_job_continues_only_when_declared_repeatable(self):
        for allowed, starts in ((False, 1), (True, 2)):
            with self.subTest(allowed=allowed):
                self.setUp()
                config = self.policy(supersede_uncertain=allowed, after_completion_seconds=60)
                self.interrupted(config)
                self.tick(config, 259)
                self.assertEqual(len(self.host.starts), 1)
                self.tick(config, 260)
                self.assertEqual(len(self.host.starts), starts)

    def test_external_effects_can_never_be_superseded(self):
        with self.assertRaisesRegex(ValueError, "supersede_uncertain"):
            self.policy(replay_safe=False, supersede_uncertain=True,
                        receipt={"path": "/srv/sent.json", "contract": "jobmarshal/v1"})

    def test_verify_before_replacing_the_previous_freshness_clock(self):
        path = self.directory.resolve() / "output"
        config = self.policy(receipt={"path": str(path)}, freshness_seconds=60)
        for t in (100, 200):
            self.request(config, t)
            self.tick(config, t)
            path.write_text(str(t))
            os.utime(path, (t + 10, t + 10))
            self.host.finish(BACKUP)
            row = self.tick(config, t + 40)[BACKUP]
        first, second = row["recent_runs"]
        self.assertNotIn("freshness_late_seconds", first)
        self.assertEqual(second["freshness_late_seconds"], 40)

    def test_request_history_distinguishes_merged_turns_and_deadlines(self):
        config = self.policy(max_queue_seconds=30)
        for t in (100, 110, 125):
            self.request(config, t)
        self.tick(config, 150)
        self.host.finish(BACKUP)
        self.tick(config, 200)
        self.request(config, 210)
        self.tick(config, 210)
        self.host.finish(BACKUP)
        runs = self.tick(config, 260)[BACKUP]["recent_runs"]
        self.assertEqual([(r["coalesced"], r["queue_deadline_missed"]) for r in runs],
                         [(2, True), (0, False)])

    def test_request_peak_includes_retries_but_resets_for_the_next_request(self):
        config = self.policy(retry_exit_codes=[75], max_attempts=2, retry_delay_seconds=5)
        self.request(config, 100)
        self.tick(config, 107)
        self.host.data[BACKUP]["MemoryPeak"] = str(1000 * 1024**2)
        self.host.finish(BACKUP, status=75, result="exit-code")
        self.tick(config, 150)
        self.tick(config, 160)
        self.host.data[BACKUP]["MemoryPeak"] = str(100 * 1024**2)
        self.host.finish(BACKUP)
        row = self.tick(config, 200)[BACKUP]
        self.assertEqual(row["last_run"]["peak_mib"], 100)
        self.assertEqual(row["recent_runs"][-1]["peak_mib"], 1000)
        self.request(config, 210)
        self.tick(config, 210)
        self.host.finish(BACKUP)
        self.assertEqual(self.tick(config, 250)[BACKUP]["recent_runs"][-1]["peak_mib"], 100)

    def test_every_finished_request_is_remembered_once(self):
        config = self.policy(retry_exit_codes=[75], max_attempts=2, retry_delay_seconds=5)
        self.request(config, 100)
        self.tick(config, 107)
        self.host.finish(BACKUP, status=75, result="exit-code")
        self.assertNotIn("recent_runs", self.tick(config, 150)[BACKUP])
        self.tick(config, 160)
        self.host.finish(BACKUP)
        self.tick(config, 200)
        rows = self.tick(config, 200)[BACKUP]["recent_runs"]
        self.assertEqual([(r["state"], r["attempts"], r["wait_seconds"]) for r in rows], [("succeeded", 2, 7)])
        for index in range(evidence.LIMIT + 5):
            now = 1000 + index * 100
            self.request(config, now)
            self.tick(config, now)
            self.host.finish(BACKUP)
            row = self.tick(config, now + 50)[BACKUP]
        self.assertEqual(len(row["recent_runs"]), evidence.LIMIT)


class Guaranteed(Case):
    def start(self, **job):
        self.setUp()
        config = queue.policy({"max_parallel": 1, "reserve_mib": 2000, "jobs": {
            BACKUP: {"lane": "a", "memory_mib": 100}, AUDIT: {"lane": "b", "guaranteed": True, **job}}})
        self.host.free = 3000
        self.request(config, 100)
        self.tick(config, 100)
        self.host.free = 500
        self.request(config, 110, AUDIT)
        row = self.tick(config, 110)[AUDIT]
        self.assertEqual(self.host.starts[0], BACKUP)
        return len(self.host.starts) == 2, row["reason"]

    def test_full_slots_and_the_shared_reserve_never_hold_it(self):
        self.assertTrue(self.start()[0])
        self.assertFalse(self.start(guaranteed=False)[0])
        with self.assertRaises(ValueError):
            self.policy(guaranteed=1)

    def test_its_own_thresholds_and_exclusions_still_apply(self):
        for rule, reason in (({"min_available_mib": 600}, "available memory"), ({"lane": "a"}, "lane occupied: a"),
                             ({"block_units": [BACKUP]}, f"conflicts with {BACKUP}")):
            with self.subTest(rule=rule):
                started, why = self.start(**rule)
                self.assertFalse(started)
                self.assertIn(reason, why)


class Adaptive(Case):
    def config(self, ceiling=8, low=2):
        return queue.policy({"max_parallel": ceiling, "jobs": {},
                             "adaptive_parallel": {"min": low, "max_memory_full_avg60": 4}})

    def test_burst_observes_reduced_limit_before_any_new_starts(self):
        config = queue.policy({"max_parallel": 3, "adaptive_parallel": {
            "min": 1, "max_memory_full_avg60": 5, "max_io_full_avg60": 30},
            "jobs": {unit: {"lane": unit} for unit in (BACKUP, AUDIT, IMPORT)}})
        (self.directory / "capacity.json").write_text('{"limit": 3}')
        for unit in config["jobs"]:
            self.request(config, 900, unit)
        self.host.resources = lambda jobs: {"available_mib": 8000, "memory_full_avg60": 1, "io_full_avg60": 50}
        self.tick(config, 1000)
        self.assertEqual(len(self.host.starts), 1)
        self.assertEqual(capacity.read(self.directory)["limit"], 1)

    def test_limit_grows_only_with_demand_and_low_pressure(self):
        config, saved = self.config(), {}
        saved = capacity.adjust(config, saved, 0.1, 1000, limited=False)
        self.assertEqual(saved["limit"], 2)
        for now, expected in ((1000, 3), (1100, 3), (1300, 4), (9000, 5)):
            saved = capacity.adjust(config, saved, 0.1, now, limited=True)
            self.assertEqual(saved["limit"], expected)
        for pressure in (3, None):
            self.assertEqual(capacity.adjust(config, saved, pressure, 99999, limited=True)["limit"], 5)

    def test_pressure_halves_and_bounds_always_hold(self):
        config, saved = self.config(), {"limit": 8, "changed_at": 0}
        limits = []
        for now in (100, 130, 160, 220, 280):
            saved = capacity.adjust(config, saved, 9, now, limited=True)
            limits.append(saved["limit"])
        self.assertEqual(limits, [4, 4, 2, 2, 2])
        self.assertEqual(capacity.adjust(config, {"limit": 6, "changed_at": 99}, 0, 100,
                                         limited=True, memory_failure=True)["limit"], 3)
        self.assertEqual(capacity.adjust(config, {"limit": 500}, 0, 100, limited=False)["limit"], 8)

    def test_backward_clock_never_postpones_relief(self):
        saved = {"limit": 8, "changed_at": 90_000}
        self.assertEqual(capacity.adjust(self.config(), saved, 90, 10_000, limited=False)["limit"], 4)

    def test_only_work_held_by_the_limit_alone_raises_it(self):
        config = queue.policy({"max_parallel": 3, "adaptive_parallel": {"min": 1, "max_memory_full_avg60": 4},
                               "jobs": {BACKUP: {"lane": "a"}, AUDIT: {"lane": "a"}, IMPORT: {"lane": "b"}}})
        self.host.memory = 100_000
        for unit in (BACKUP, AUDIT):
            self.request(config, 1000, unit)
        self.tick(config, 1000)
        self.assertEqual(capacity.read(self.directory).get("limit"), 1)
        queue.set_paused(self.directory, config["jobs"], IMPORT, True, 1010)
        self.request(config, 1010, IMPORT)
        self.tick(config, 1015)
        self.assertEqual(capacity.read(self.directory)["limit"], 1)
        queue.set_paused(self.directory, config["jobs"], IMPORT, False, 1020)
        self.tick(config, 1030)
        self.assertEqual(capacity.read(self.directory)["limit"], 2)

    def test_memory_kill_halves_once_even_when_the_outcome_is_ambiguous(self):
        config = self.config()
        row = {"finished_at": 1000, "last_run": {"finished_at": 1000, "result": "oom-kill",
                                                 "classification": "ambiguous_effect"}}
        (self.directory / "capacity.json").write_text('{"limit": 8}')
        queue.tune(self.directory, config, {BACKUP: row}, {"memory_full_avg60": 0}, 1000, False)
        self.assertEqual(capacity.read(self.directory)["limit"], 4)
        queue.tune(self.directory, config, {BACKUP: row}, {"memory_full_avg60": 0}, 1000, False)
        self.assertEqual(capacity.read(self.directory)["limit"], 4)
        # The next request is lost to a reboot. Its end is new, but the memory kill is not.
        row["finished_at"] = 2000
        queue.tune(self.directory, config, {BACKUP: row}, {"memory_full_avg60": 0}, 2000, False)
        self.assertEqual(capacity.read(self.directory)["limit"], 4)

    def test_damaged_record_uses_the_safe_minimum_and_dispatch_continues(self):
        for text in ("[" * 200_000, "{broken"):
            (self.directory / "capacity.json").write_text(text)
            self.assertEqual(capacity.current(self.directory, self.config()), 2)
        config = queue.policy({"max_parallel": 3, "adaptive_parallel": {"min": 1, "max_memory_full_avg60": 4},
                               "jobs": {BACKUP: {"lane": "a"}, AUDIT: {"lane": "b"}}})
        for unit in (BACKUP, AUDIT):
            self.request(config, 1000, unit)
        self.tick(config, 1000)
        self.assertEqual(len(self.host.starts), 1)
        self.tick(config, 1015)
        self.assertEqual(sorted(self.host.starts), sorted([BACKUP, AUDIT]))
        self.assertEqual(json.loads((self.directory / "capacity.json").read_text())["limit"], 2)

    def test_invalid_ranges_are_rejected(self):
        for settings in ({"min": 9, "max_memory_full_avg60": 4}, {"min": 1}, {"min": True, "max_memory_full_avg60": 4},
                         {"min": 1, "max_memory_full_avg60": 0}):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                queue.policy({"max_parallel": 8, "adaptive_parallel": settings})


class Trials(Case):
    def under(self, runs, identity):
        return [{"policies": [identity], **r} for r in runs]

    def begin(self, runs=None, patch=None, **options):
        self.config = self.policy(memory_mib=400, priority=50)
        runs = runs or [result(i * 100, wait=60) for i in range(10)]
        self.seed(self.under(runs, trials.identity(self.config["jobs"][BACKUP])))
        return trials.start(self.directory, self.config, BACKUP, patch or {"priority": 80}, "test",
                            now=2000, **options)

    def finish(self, runs, now=9000):
        with queue.locked(self.directory) as (path, state):
            trial = trials.read(self.directory).get("current", {}).get(BACKUP, {})
            state[BACKUP]["recent_runs"].extend(self.under(runs, trial.get("id")))
            queue.save(path, state)
        queue.tune(self.directory, self.config, state, {}, now, False)
        return trials.read(self.directory)

    def live(self):
        return trials.overlay(self.directory, self.config)["jobs"][BACKUP]["priority"]

    def test_faster_runs_cannot_hide_regressions(self):
        fields = dict(verification="verified", work_status="complete", committed=100,
                      peak_mib=200, coalesced=0, queue_deadline_missed=False, attempts=2, freshness_late_seconds=0)
        cases = [
            (dict(committed=10), "less verified work"),
            (dict(work_status="no_work", committed=0), "fewer productive runs"),
            (dict(attempts=6), "more retries"),
            (dict(coalesced=1), "more coalesced requests"),
            (dict(queue_deadline_missed=True), "more missed queue deadlines"),
            (dict(freshness_late_seconds=12), "more missed freshness targets"),
            (dict(peak_mib=500), "higher peak memory"),
            (dict(peak_mib=None), "incomplete peak memory evidence"),
            (dict(committed=None), "incomplete work evidence"),
            (dict(duration_seconds=None), "timing evidence missing"),
            (dict(wait_seconds=500), "worse max wait seconds"),
        ]
        for change, reason in cases:
            with self.subTest(change=change):
                self.setUp()
                self.begin([result(i, wait=60, **fields) for i in range(20)], min_runs=20)
                faster = [result(2100 + i, wait=5, **fields) for i in range(20)]
                faster[-1].update(change)
                data = self.finish(faster)
                self.assertEqual(self.live(), 50)
                self.assertEqual(data["history"][-1]["outcome"], reason)

    def test_batch_speed_without_work_counts_is_inconclusive(self):
        self.begin(patch={"batch": {"min": 5, "max": 10, "target_seconds": 30}})
        data = self.finish([result(2100 + i, wait=1) for i in range(10)])
        self.assertEqual(data["history"][-1]["outcome"], "batch change needs verified work counts")

    def test_a_smaller_freshness_gap_cannot_hide_a_larger_one(self):
        self.begin([result(i, wait=60, verification="verified", freshness_late_seconds=10)
                    for i in range(10)])
        runs = [result(2100 + i, wait=1, verification="verified", freshness_late_seconds=0)
                for i in range(10)]
        runs[-1]["freshness_late_seconds"] = 90
        data = self.finish(runs)
        self.assertEqual(data["history"][-1]["outcome"], "longer freshness breach")

    def test_fewer_missed_turns_can_win_without_a_speedup(self):
        work = dict(verification="verified", work_status="complete", committed=100)
        self.begin([result(i, coalesced=1, **work) for i in range(10)])
        data = self.finish([result(2100 + i, coalesced=0, **work) for i in range(10)])
        self.assertEqual(data["current"][BACKUP]["status"], "kept")
        self.assertEqual(data["current"][BACKUP]["result"]["committed"], 1000)

    def test_a_kept_trial_is_withdrawn_after_a_memory_kill(self):
        self.begin()
        self.finish([result(2100 + i, wait=5) for i in range(10)])
        data = self.finish([result(9100, state="failed", result="oom-kill")], now=9200)
        self.assertEqual(self.live(), 50)
        self.assertEqual(data["history"][-1]["status"], "reverted")

    def test_changed_receipt_invalidates_an_unrelated_priority_trial(self):
        self.begin()
        self.config = self.policy(memory_mib=400, priority=50, receipt={"path": "/new"})
        self.assertEqual(self.live(), 50)
        self.assertEqual(self.finish([])["history"][-1]["status"], "cancelled")

    def test_missing_turn_counts_are_unknown_and_cannot_win(self):
        self.begin()
        data = self.finish([result(2100 + i, wait=5, coalesced=0) for i in range(10)])
        last = data["history"][-1]
        self.assertIsNone(last["baseline"]["coalesced"])
        self.assertEqual(last["outcome"], "incomplete coalescing evidence")

    def test_improvement_is_kept_until_the_policy_adopts_it(self):
        self.begin()
        self.assertEqual(self.live(), 80)
        self.assertEqual(self.finish([result(2100 + i, wait=5) for i in range(9)])["current"][BACKUP]["status"], "active")
        data = self.finish([result(2200, wait=5)])
        self.assertEqual(data["current"][BACKUP]["status"], "kept")
        self.assertEqual(self.live(), 80)
        found = advise.recommend(self.config, {}, current_trials=data["current"])
        self.assertEqual([(r["kind"], r["trial"]) for r in found], [("adopt_trial", {"priority": 80})])
        self.config = self.policy(memory_mib=400, priority=80)
        self.assertEqual(self.finish([])["history"][-1]["status"], "adopted")

    def test_worse_or_unproven_changes_are_undone(self):
        cases = {
            "worse mean wait seconds": [result(2100 + i, wait=100) for i in range(10)],
            "no measured improvement": [result(2100 + i, wait=60) for i in range(10)],
            "fewer succeeded runs": [result(2100 + i, wait=1) for i in range(9)] + [result(2110, state="failed")],
            "fewer first attempt runs": [result(2100 + i, wait=1, attempts=2) for i in range(10)],
            "memory kill during the trial": [result(2100, state="uncertain", result="oom-kill",
                                                    classification="ambiguous_effect")],
            "more unsuccessful runs than the whole comparison window": [result(2100 + i, state="failed") for i in range(2)],
            "timing evidence missing": [result(2100 + i, wait=1, duration=None) for i in range(10)],
        }
        for reason, runs in cases.items():
            with self.subTest(reason=reason):
                self.setUp()
                self.begin()
                runs = [{**r, "finished_at": 3000} for r in runs]
                data = self.finish(runs)
                self.assertEqual((data["history"][-1]["status"], data["history"][-1]["outcome"]), ("reverted", reason))
                self.assertEqual(self.live(), 50)

    def test_expiry_policy_change_and_operator_stop_restore_the_installed_values(self):
        self.begin(max_days=1)
        self.assertEqual(self.finish([], now=2000 + 86400)["history"][-1]["status"], "expired")
        self.assertEqual(self.live(), 50)
        trials.start(self.directory, self.config, BACKUP, {"priority": 80}, "again", now=2000)
        self.config = self.policy(memory_mib=400, priority=60)
        self.assertEqual(self.live(), 60)
        self.assertEqual(self.finish([])["history"][-1]["status"], "cancelled")
        self.seed(self.under([result(i) for i in range(10)], trials.identity(self.config["jobs"][BACKUP])))
        trials.start(self.directory, self.config, BACKUP, {"priority": 80}, "again", now=2000)
        self.assertEqual(trials.stop(self.directory, BACKUP, 2100)["status"], "stopped")
        self.assertEqual(self.live(), 60)

    def test_only_bounded_tuning_values_can_change(self):
        for patch in ({"replay_safe": True}, {"receipt": None}, {"locks": []}, {"priority": 101}, {"memory_mib": -1}, {},
                      {"priority": 50}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                self.setUp()
                self.begin(patch=patch or {"nothing": 1})
        self.setUp()
        with self.assertRaisesRegex(ValueError, "earlier results"):
            self.begin(runs=[result(1)])

    def test_damaged_trial_records_leave_dispatch_on_the_installed_policy(self):
        self.begin()
        good = json.loads((self.directory / "trials.json").read_text())
        damaged = ["[" * 200_000, "[", "[]", '{"current": 3}', json.dumps({"current": {BACKUP: 7}})]
        for key, value in (("patch", {"locks": ["/x"]}), ("patch", {"priority": 900}), ("previous", None), ("baseline", {}), ("min_runs", "x"),
                           ("status", "kept")):
            damaged.append(json.dumps({"current": {BACKUP: {**good["current"][BACKUP], key: value}}}))
        for text in damaged:
            with self.subTest(text=text[:60]):
                (self.directory / "trials.json").write_text(text)
                self.assertEqual(self.live(), 50)
                self.host = Host()
                self.request(self.config, 5000)
                self.tick(self.config, 5001)
                self.assertEqual(self.host.starts, [BACKUP])
                self.host.finish(BACKUP)
                self.tick(self.config, 5100)

    def test_dispatch_uses_the_trial_value(self):
        config = queue.policy({"jobs": {BACKUP: {"priority": 10}, AUDIT: {"priority": 20}}})
        self.seed(self.under([result(i, wait=60) for i in range(10)], trials.identity(config["jobs"][BACKUP])))
        trials.start(self.directory, config, BACKUP, {"priority": 90}, "order", now=50)
        for unit in (AUDIT, BACKUP):
            self.request(config, 100, unit)
        self.tick(config, 101)
        self.assertEqual(self.host.starts, [BACKUP])


    def test_one_damaged_trial_or_capacity_file_leaves_the_other_safeguards_working(self):
        self.begin()
        data = json.loads((self.directory / "trials.json").read_text())
        data["current"] = {AUDIT: {"status": "active"}, **data["current"]}
        (self.directory / "trials.json").write_text(json.dumps(data))
        self.config = {**self.config, "max_parallel": 8, "adaptive_parallel": {"min": 2, "max_memory_full_avg60": 5}}
        (self.directory / "capacity.json").write_text('{"limit": 8, "changes": [1]}')
        with queue.locked(self.directory) as (_, state):
            pass
        trial = data["current"][BACKUP]["id"]
        state[BACKUP]["recent_runs"] += self.under([result(2100, state="failed", result="oom-kill")], trial)
        queue.tune(self.directory, self.config, state, {"memory_full_avg60": 50}, 9000, False)
        self.assertEqual(trials.read(self.directory)["history"][-1]["status"], "reverted")
        self.assertEqual(capacity.read(self.directory)["limit"], 4)
        advise.recommend(self.config, state, saved_capacity=capacity.read(self.directory),
                         current_trials=trials.read(self.directory)["current"])

    def test_numbers_that_cannot_be_saved_or_compared_mean_no_trial(self):
        self.begin()
        good = json.loads((self.directory / "trials.json").read_text())
        for value in ("NaN", "1e999", "1" + "0" * 400, "[" * 3000 + "]" * 3000):
            with self.subTest(value=value[:20]):
                text = json.dumps(good).replace('"p95_wait_seconds": 60', f'"p95_wait_seconds": {value}')
                self.assertIn(value, text)
                (self.directory / "trials.json").write_text(text)
                self.assertEqual(self.live(), 50)
                json.dumps(trials.read(self.directory), allow_nan=False, indent=2)
                self.finish([])

    def test_recovery_from_a_bad_trial_is_not_an_improvement(self):
        self.begin()
        self.assertEqual(self.finish([result(2100 + i, wait=300) for i in range(10)])["history"][-1]["status"], "reverted")
        start = lambda: trials.start(self.directory, self.config, BACKUP, {"cooldown_seconds": 901}, "no-op", now=9100)
        self.assertEqual(start()["baseline"]["mean_wait_seconds"], 60)
        data = self.finish([result(9200 + i, wait=60) for i in range(10)])
        self.assertEqual(data["history"][-1]["outcome"], "no measured improvement")
        self.config = self.policy(memory_mib=500, priority=50)
        with self.assertRaisesRegex(ValueError, "found 0"):
            start()

    def test_a_request_that_saw_two_policies_counts_for_neither(self):
        self.config = self.policy(memory_mib=400, priority=50)
        installed = trials.identity(self.config["jobs"][BACKUP])
        self.seed(self.under([result(i) for i in range(10)], installed))
        self.request(self.config, 1000)
        self.tick(self.config, 1001)
        trial = trials.start(self.directory, self.config, BACKUP, {"priority": 80}, "test", now=1002)
        self.host.finish(BACKUP)
        row = self.tick(self.config, 1050)[BACKUP]
        self.assertEqual(row["recent_runs"][-1]["policies"], [installed, trial["id"]])
        self.assertEqual(trials.results(trial, row["recent_runs"]), [])
        self.request(self.config, 1100)
        self.tick(self.config, 1101)
        self.host.finish(BACKUP)
        row = self.tick(self.config, 1150)[BACKUP]
        self.assertEqual(len(trials.results(trial, row["recent_runs"])), 1)

    def test_the_job_reads_the_batch_under_trial(self):
        policy = {"jobs": {BACKUP: {"batch": {"min": 10, "max": 10, "target_seconds": 60}}}}
        config = queue.policy(policy)
        self.seed(self.under([result(i) for i in range(10)], trials.identity(config["jobs"][BACKUP])))
        trials.start(self.directory, config, BACKUP, {"batch": {"min": 50, "max": 100, "target_seconds": 60}}, "test", now=50)
        installed = self.directory / "policy.json"
        installed.write_text(json.dumps(policy))
        printed = io.StringIO()
        command = ["jobmarshal", "--config", str(installed), "--state-dir", str(self.directory), "batch-size", BACKUP]
        with contextlib.redirect_stdout(printed), patch("sys.argv", command):
            code = main()
        self.assertEqual((code, printed.getvalue().strip()), (0, "50"))


class Advice(Case):
    def test_rare_stalls_and_expensive_empty_runs(self):
        runs = [result(i, duration=70, work_status="no_work", verification="verified") for i in range(10)]
        runs[-1].update(wait_seconds=1100, wait_by_reason={"memory pressure": 1090})
        found = advise.recommend(self.policy(), {BACKUP: {"recent_runs": runs}})
        facts = {item["kind"]: item["evidence"] for item in found}
        self.assertEqual(facts["long_wait"]["max_wait_seconds"], 1100)
        self.assertEqual(facts["long_wait"]["blocked_by"], "memory pressure")
        self.assertEqual(facts["long_wait"]["blocked_seconds"], 1090)
        self.assertEqual(facts["long_wait"]["wait_by_reason"], {"memory pressure": 1090})
        self.assertEqual(facts["empty_work"]["seconds"], 700)
        short = [result(1, duration=0, work_status="no_work", verification="verified")] * 10
        self.assertNotIn("empty_work", [r["kind"] for r in advise.recommend(
            self.policy(), {BACKUP: {"recent_runs": short}})])
        self.assertIn("long_wait", [r["kind"] for r in advise.recommend(
            self.policy(), {BACKUP: {"recent_runs": [result(1, wait=3600)]}})])

    def kinds(self, runs, *, calendar=True, **job):
        config = self.policy(**job)
        found = advise.recommend(config, {BACKUP: {"recent_runs": runs}}, calendar_units={BACKUP} if calendar else ())
        return {r["kind"]: r for r in found}

    receipt = {"path": "/srv/out.json"}

    def test_wait_seconds_outweigh_poll_counts_and_require_a_majority(self):
        runs = [result(i, wait=120, held_by="parallel limit",
                       wait_by_reason={"parallel limit": 10, "memory pressure": 110}) for i in range(6)]
        found = self.kinds(runs, receipt=self.receipt)
        self.assertEqual(list(found), ["resource_pressure"])
        self.assertEqual(found["resource_pressure"]["evidence"]["blocked_seconds"], 660)
        for reasons in ({"lock": 60, "memory pressure": 60}, {"paused": 120}, {"lock": 10}):
            for run in runs:
                run["wait_by_reason"] = reasons
            self.assertEqual(list(self.kinds(runs, receipt=self.receipt)), ["contention"])

    def test_no_memory_cut_after_a_kill(self):
        runs = [result(i, peak_mib=100) for i in range(5)]
        runs.append(result(10, state="uncertain", result="oom-kill"))
        self.assertNotIn("memory_over_reserved", self.kinds(runs, memory_mib=1000))

    def test_freshness_warning_is_advisory_and_includes_retry_delay(self):
        config = self.policy(receipt=self.receipt, freshness_seconds=600)
        runs = [result(i, duration=40, verification="verified") for i in range(3)]
        row = dict(state="retry_wait", retry_at=1060, requested_at=970, last_verified_at=500,
                   recent_runs=runs, reason="waiting for retry")
        def warnings():
            return advise.recommend(config, {BACKUP: row}, now=1000)
        warning, = warnings()
        self.assertEqual(warning["kind"], "freshness_risk")
        self.assertEqual(warning["evidence"]["slack_seconds"], -10)
        self.assertEqual(warning["evidence"]["priority_boost"], 0)
        row["paused"] = True
        self.assertFalse(warnings())
        row["paused"] = False
        runs[-1]["verification"] = "exit_only"
        self.assertFalse(warnings())

    def test_regular_wait_suggests_a_bounded_schedule_shift(self):
        runs = [result(i * 1000, wait=170 + i, held_by="lock") for i in range(6)]
        found = self.kinds(runs, receipt=self.receipt)
        self.assertEqual(list(found), ["move_schedule"])
        self.assertEqual(found["move_schedule"]["evidence"]["shift_seconds"], 180)
        self.assertEqual(list(self.kinds(runs, receipt=self.receipt, calendar=False)), ["contention"])

    def test_irregular_waits_and_full_slots_get_different_advice(self):
        runs = [result(i * 9000, wait=w, held_by="lock") for i, w in enumerate((61, 70, 90, 2000, 3000))]
        self.assertEqual(list(self.kinds(runs, receipt=self.receipt)), ["contention"])
        runs = [result(i, wait=90, held_by="parallel limit") for i in range(6)]
        self.assertEqual(list(self.kinds(runs, receipt=self.receipt)), ["parallel_limit"])

    def test_memory_and_output_advice_needs_enough_samples(self):
        runs = [result(i, peak_mib=100 + i) for i in range(5)]
        found = self.kinds(runs)
        self.assertEqual(found["memory_unreserved"]["trial"], {"memory_mib": 130})
        self.assertIn("unproven_output", found)
        self.assertFalse(self.kinds(runs[:4]))
        self.assertIn("memory_over_reserved", self.kinds(runs, memory_mib=1000))
        self.assertFalse(self.kinds(runs, memory_mib=200, receipt=self.receipt))

    def test_one_failure_is_not_a_pattern(self):
        bad = [result(i, state="failed", classification="timeout") for i in range(2)]
        self.assertFalse(self.kinds(bad[:1]))
        self.assertEqual(self.kinds(bad)["recurring_failure"]["evidence"]["repeats"], 2)


class Incidents(Case):
    def steps(self, report):
        return [step["action"] for step in report["next_steps"]]

    def test_failure_streak_reports_its_start_and_the_last_good_run(self):
        config = self.policy(failure_threshold=2, cooldown_seconds=600)
        now = 100
        for status in (0, 1, 1):
            self.request(config, now)
            self.tick(config, now)
            self.host.finish(BACKUP, status=status, result="exit-code" if status else "success")
            self.tick(config, now + 50)
            now += 100
        report = incident.build(self.directory, config, BACKUP, now)
        self.assertEqual((report["open"], report["failed_in_a_row"], report["started_at"], report["last_success_at"]),
                         (True, 2, 200, 150))
        self.assertEqual(self.steps(report), ["inspect_failure", "read_journal", "respect_cooldown"])
        self.assertTrue(report["history"]["events"])

    def test_uncertain_work_gets_the_step_that_matches_its_replay_rule(self):
        contract = {"path": str(self.directory / "sent.json"), "contract": "jobmarshal/v1"}
        for options, expected in (({"supersede_uncertain": True}, "await_next_request"), ({}, "resolve_after_inspection"),
                                  ({"replay_safe": False, "receipt": contract}, "reconcile_externally")):
            with self.subTest(expected=expected):
                config = self.policy(**options)
                self.seed([result(1)], state="uncertain", resolution_id="abc", started_at=1)
                self.assertEqual(self.steps(incident.build(self.directory, config, BACKUP, 100))[-1], expected)

    def test_healthy_and_unknown_services(self):
        config = self.policy()
        self.seed([result(1)], reason="done")
        self.assertFalse(incident.build(self.directory, config, BACKUP, 100)["open"])
        with self.assertRaises(ValueError):
            incident.build(self.directory, config, IMPORT, 100)


if __name__ == "__main__":
    unittest.main()
