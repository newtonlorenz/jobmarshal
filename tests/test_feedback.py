"""Recovery from uncertain work, adaptive limits, policy trials, advice and incidents."""

import json
import tempfile
import unittest
from pathlib import Path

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


class Adaptive(Case):
    def config(self, ceiling=8, low=2):
        return queue.policy({"max_parallel": ceiling, "jobs": {},
                             "adaptive_parallel": {"min": low, "max_memory_full_avg60": 4}})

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

    def test_damaged_record_uses_the_safe_minimum_and_dispatch_continues(self):
        (self.directory / "capacity.json").write_text("{broken")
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
    def begin(self, runs=None, patch=None, **options):
        self.config = self.policy(memory_mib=400, priority=50)
        self.seed(runs or [result(i * 100, wait=60) for i in range(10)])
        return trials.start(self.directory, self.config, BACKUP, patch or {"priority": 80}, "test",
                            now=2000, **options)

    def finish(self, runs, now=9000):
        with queue.locked(self.directory) as (path, state):
            state[BACKUP]["recent_runs"].extend(runs)
            queue.save(path, state)
        queue.tune(self.directory, self.config, state, {}, now, False)
        return trials.read(self.directory)

    def live(self):
        return trials.overlay(self.directory, self.config)["jobs"][BACKUP]["priority"]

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
            "memory kill during the trial": [result(2100, state="failed", classification="oom_kill")],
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
        damaged = ["[", "[]", '{"current": 3}', json.dumps({"current": {BACKUP: 7}})]
        for key, value in (("patch", {"locks": ["/x"]}), ("patch", {"priority": 900}), ("previous", None)):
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
        self.seed([result(i, wait=60) for i in range(10)])
        trials.start(self.directory, config, BACKUP, {"priority": 90}, "order", now=50)
        for unit in (AUDIT, BACKUP):
            self.request(config, 100, unit)
        self.tick(config, 101)
        self.assertEqual(self.host.starts, [BACKUP])


class Advice(Case):
    def kinds(self, runs, *, calendar=True, **job):
        config = self.policy(**job)
        found = advise.recommend(config, {BACKUP: {"recent_runs": runs}}, calendar_units={BACKUP} if calendar else ())
        return {r["kind"]: r for r in found}

    receipt = {"path": "/srv/out.json"}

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
