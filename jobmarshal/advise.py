"""Turn retained results into bounded, reviewable recommendations. Nothing here changes a job."""

import json
import time
from collections import Counter

from . import capacity, evidence, queue, trials

MIN_RUNS = 5
SLOW_WAIT = 60


def suggestion(unit, kind, message, sample, *, patch=None, **facts):
    result = {"unit": unit, "kind": kind, "message": message, "sample": sample, "evidence": facts}
    if patch:
        result["trial"] = patch
    return result


def failures(unit, job, runs):
    bad = [r for r in runs if r["state"] in {"failed", "uncertain"}]
    if not bad:
        return
    causes = Counter(r.get("classification", "unknown") for r in bad)
    cause, repeats = causes.most_common(1)[0]
    if repeats < 2:
        return
    text = {
        "timeout": "Repeated timeouts. Compare progress and lock waits with the limit before raising it.",
        "oom_kill": "Repeated memory kills. Reduce the batch or raise the service limit, then its reservation.",
        "receipt": "Runs exit successfully without the expected output. Check the producer before trusting exit codes.",
        "interrupted": "Runs were interrupted. Check reboots, deployments and stops around these times.",
        "retryable_exit": "Retries keep running out. The dependency stays unavailable longer than the backoff.",
    }.get(cause, "The same kind of failure repeats. Inspect its first occurrence.")
    yield suggestion(unit, "recurring_failure", text, len(runs), cause=cause, repeats=repeats,
                     first_at=min(r["finished_at"] for r in bad if r.get("classification", "unknown") == cause))


def memory(unit, job, runs):
    peaks = [r["peak_mib"] for r in runs if r.get("peak_mib")]
    if len(peaks) < MIN_RUNS:
        return
    wanted = (max(peaks) * 5 + 3) // 4
    reserved = job["memory_mib"]
    if not reserved:
        yield suggestion(unit, "memory_unreserved", "Admission cannot plan for this job's memory. Declare a reservation.",
                         len(peaks), patch={"memory_mib": wanted}, highest_peak_mib=max(peaks))
    elif reserved > 2 * wanted and reserved - wanted >= 256:
        yield suggestion(unit, "memory_over_reserved", "The reservation is over twice what recent runs needed.",
                         len(peaks), patch={"memory_mib": wanted}, highest_peak_mib=max(peaks), reserved_mib=reserved)


def waiting(unit, job, runs, calendar):
    waits = [r for r in runs if r.get("wait_seconds") is not None]
    slow = [r for r in waits if r["wait_seconds"] >= SLOW_WAIT]
    if len(waits) < MIN_RUNS or len(slow) * 2 < len(waits):
        longest = max((r["wait_seconds"] for r in waits), default=0)
        if longest >= (job.get("max_queue_seconds") or 600):
            observed = Counter()
            for run in waits:
                observed.update(run.get("wait_by_reason", {}))
            yield suggestion(unit, "long_wait", "An unusually long wait can hide behind a low median. "
                             "Check output age and the longest hold.", len(waits),
                             max_wait_seconds=longest, wait_by_reason=dict(observed),
                             total_wait_seconds=sum(r["wait_seconds"] for r in waits))
        return
    blockers = Counter(r["held_by"] for r in slow if r.get("held_by"))
    blocker = blockers.most_common(1)[0][0] if blockers else None
    median = evidence.percentile([r["wait_seconds"] for r in slow], 50)
    facts = {"slow_runs": len(slow), "median_wait_seconds": median, "blocked_by": blocker}
    if blocker in {"parallel limit", "another managed job is active"}:
        yield suggestion(unit, "parallel_limit", "Most runs wait for a free slot. Review the limit or allow it to adapt.",
                         len(waits), **facts)
    elif calendar and median <= 3600:
        # A later start only helps when the wait is similar every time.
        spread = evidence.percentile([r["wait_seconds"] for r in slow], 90) - evidence.percentile(
            [r["wait_seconds"] for r in slow], 10)
        if spread <= max(120, median):
            minutes = max(1, -(-median // 60))
            yield suggestion(unit, "move_schedule", f"Start about {minutes} min later to miss a regular conflict.",
                             len(waits), **facts, shift_seconds=minutes * 60)
        else:
            yield suggestion(unit, "contention", "Waits are long and irregular. Shorten the blocking job or split it.",
                             len(waits), **facts)
    else:
        yield suggestion(unit, "contention", "Most runs wait a long time. Inspect the blocking condition.",
                         len(waits), **facts)


def outputs(unit, job, runs):
    done = [r for r in runs if r["state"] == "succeeded"]
    empty = [r for r in done if r.get("verification") == "verified" and r.get("work_status") == "no_work"]
    seconds = sum(r.get("duration_seconds") or 0 for r in empty)
    if len(done) >= MIN_RUNS and len(empty) * 2 >= len(done) and seconds >= 300:
        yield suggestion(unit, "empty_work", "Check for changed inputs before expensive scans. Keep periodic "
                         "reconciliation.", len(done), empty_runs=len(empty), seconds=seconds)
    if len(done) >= MIN_RUNS and not job["receipt"]:
        yield suggestion(unit, "unproven_output", "Success rests on the exit code alone. Add an output check.", len(done))


def recommend(config, state, *, calendar_units=(), saved_capacity=None, current_trials=None):
    results = []
    for unit, job in sorted(config["jobs"].items()):
        runs = state.get(unit, {}).get("recent_runs", [])
        for rule in (failures, memory, outputs):
            results.extend(rule(unit, job, runs))
        results.extend(waiting(unit, job, runs, unit in calendar_units))
        trial = (current_trials or {}).get(unit)
        if isinstance(trial, dict) and trial.get("status") == "kept":
            results.append(suggestion(unit, "adopt_trial", "A trial measurably helped. Move its values into the policy.",
                                      trial["result"]["runs"], patch=trial["patch"], trial_id=trial["id"]))
    if saved_capacity and config.get("adaptive_parallel"):
        shrinks = [c for c in saved_capacity.get("changes", []) if c["to"] < c["from"]]
        if len(shrinks) >= 3:
            results.append(suggestion(None, "capacity_pressure", "Host pressure keeps lowering the parallel limit.",
                                      len(shrinks), last_at=shrinks[-1]["at"]))
    return results


def _cli(args):
    config = trials.overlay(args.state_dir, queue.policy(json.loads(args.config.read_text())))
    with queue.locked(args.state_dir) as (_, state):
        pass
    calendar = {unit for unit, job in config["jobs"].items()
                if not job["after_completion_seconds"] and not job["after_start_seconds"]}
    found = recommend(config, state, calendar_units=calendar, saved_capacity=capacity.read(args.state_dir),
                      current_trials=trials.read(args.state_dir).get("current"))
    print(json.dumps({"checked_at": int(time.time()), "recommendations": found}, indent=2, sort_keys=True))
    return 0


def register(commands):
    command = commands.add_parser("advise", help="recommend schedule, memory and reliability changes from past runs")
    command.set_defaults(coordination_handler=_cli)
