"""Try one bounded policy change, compare it with earlier runs and undo it unless it helped.

A trial overlays the installed policy inside the dispatcher's state directory. The installed file
never changes. Removing or losing the trial record always returns the job to that file.
"""

import hashlib
import json
import secrets
import time

from . import evidence, queue

TUNABLE = {"freshness_boost", "priority", "memory_mib", "cpu_slots", "max_load_per_cpu", "max_memory_full_avg60",
           "min_available_mib", "retry_delay_seconds", "cooldown_seconds", "batch"}
LIVE = {"active", "kept"}
FILE = "trials"
COUNTS = ("runs", "succeeded", "verified", "first_attempt")
TIMINGS = ("mean_wait_seconds", "p95_wait_seconds", "mean_duration_seconds")
COVERAGE = (("work_samples", "verified", "work"), ("peak_samples", "runs", "peak memory"),
            ("freshness_samples", "verified", "freshness"),
            ("coalesced_samples", "runs", "coalescing"), ("deadline_samples", "runs", "deadline"))
COSTS = (("retries", "more retries"), ("coalesced", "more coalesced requests"),
         ("freshness_misses", "more missed freshness targets"), ("deadline_misses", "more missed queue deadlines"))


def measured(summary):
    if not isinstance(summary, dict) or not all(queue.integer(summary.get(k), 0, evidence.LIMIT) for k in COUNTS):
        return False
    if not all(summary.get(k) is None or evidence.bounded(summary[k]) for k in TIMINGS):
        return False
    if "timings_complete" not in summary:
        return True  # Existing trials can still be stopped, but cannot win with a legacy baseline.
    if type(summary["timings_complete"]) is not bool or not queue.integer(summary.get("retries"), 0, 10 * evidence.LIMIT):
        return False
    if not all(queue.integer(summary.get(k), 0, summary[denominator]) for k, denominator, _ in COVERAGE):
        return False
    optional = ("max_wait_seconds", "max_late_seconds", "productive", "coalesced",
                "peak_mib", "freshness_misses", "deadline_misses")
    return (all(k in summary and (summary[k] is None or evidence.bounded(summary[k])) for k in optional)
            and "committed" in summary and (summary["committed"] is None
                 or queue.integer(summary["committed"], 0, evidence.LIMIT * 2**63)))


def well_formed(trial):
    """Check every field that later decisions read, so one damaged entry cannot affect the others."""
    return (isinstance(trial, dict) and trial.get("status") in LIVE and isinstance(trial.get("id"), str)
            and isinstance(trial.get("patch"), dict) and isinstance(trial.get("previous"), dict)
            and trial["patch"].keys() == trial["previous"].keys() and not trial["patch"].keys() - TUNABLE
            and all(type(trial.get(key)) is int and evidence.bounded(trial[key])
                    for key in ("started_at", "expires_at", "min_runs"))
            and measured(trial.get("baseline")) and trial["min_runs"] == trial["baseline"]["runs"]
            and (trial["status"] == "active" or measured(trial.get("result"))))


def read(directory):
    """Return sound entries only. A damaged one means no trial. Writers hold the queue lock."""
    data = evidence.load(directory / f"{FILE}.json")
    if not isinstance(data, dict) or not isinstance(data.get("current"), dict):
        return {}
    history = data.get("history")
    return {"current": {unit: trial for unit, trial in data["current"].items() if well_formed(trial)},
            "history": [t for t in history if isinstance(t, dict)] if isinstance(history, list) else []}


def identity(job):
    """Name the installed policy that produced a result."""
    # Adding a disabled option must not invalidate earlier measurements.
    if job.get("freshness_boost") == 0:
        job = {key: value for key, value in job.items() if key != "freshness_boost"}
    return hashlib.sha256(json.dumps(job, sort_keys=True).encode()).hexdigest()[:16]


def checked(unit, job, patch):
    if not isinstance(patch, dict) or not patch or patch.keys() - TUNABLE:
        raise ValueError("a trial may change only: " + ", ".join(sorted(TUNABLE)))
    merged = {**job, **patch}
    # Dependencies may point at other catalogue entries, which this isolated check does not know.
    queue.policy({"jobs": {unit: {**merged, "depends_on": {}}}})
    return merged


def applicable(unit, trial, jobs):
    return (unit in jobs and ("installed" not in trial or trial["installed"] == identity(jobs[unit]))
            and all(jobs[unit].get(key) == value for key, value in trial["previous"].items()))


def overlay(directory, config):
    current = read(directory).get("current", {})
    jobs = dict(config["jobs"])
    identities = {unit: identity(job) for unit, job in jobs.items()}
    for unit, trial in current.items():
        try:
            if applicable(unit, trial, jobs):
                jobs[unit] = checked(unit, jobs[unit], trial["patch"])
                identities[unit] = trial["id"]
        except (ValueError, KeyError, TypeError, AttributeError):
            continue
    return {**config, "jobs": jobs, "identities": identities}


def start(directory, config, unit, patch, reason, *, min_runs=10, max_days=14, now=None):
    now = int(time.time()) if now is None else now
    if unit not in config["jobs"]:
        raise ValueError(f"service is not managed: {unit}")
    if not reason.strip() or not queue.integer(min_runs, 5, evidence.LIMIT // 2) or not queue.integer(max_days, 1, 60):
        raise ValueError("supply a reason, 5..30 runs and 1..60 days")
    job = config["jobs"][unit]
    checked(unit, job, patch)
    previous = {key: job[key] for key in patch}
    if previous == patch:
        raise ValueError("the trial matches the installed policy")
    with queue.locked(directory) as (_, state):
        data = read(directory)
        current = data.setdefault("current", {})
        if unit in current:
            raise ValueError("this service already has a trial. Stop it first")
        # Results from an earlier trial or policy would credit this change with undoing the last one.
        before = [r for r in state.get(unit, {}).get("recent_runs", []) if r.get("policies") == [identity(job)]]
        before = before[-min_runs:]
        if len(before) < min_runs:
            raise ValueError(f"needs {min_runs} earlier results under the installed policy, found {len(before)}")
        trial = {"id": secrets.token_hex(8), "unit": unit, "patch": patch, "previous": previous,
                 "reason": reason.strip()[:240], "started_at": now, "expires_at": now + max_days * 86400,
                 "min_runs": min_runs, "baseline": evidence.summary(before), "status": "active",
                 "installed": identity(job)}
        current[unit] = trial
        queue.save(directory / f"{FILE}.json", data)
        return trial


def results(trial, runs):
    """Results whose whole life was under this trial."""
    return [r for r in runs if r.get("policies") == [trial["id"]]]


def memory_kill(trial, runs):
    # A request queued before the trial may still have run with its values.
    return any(evidence.memory_kill(r) and trial["id"] in r.get("policies", []) for r in runs)


def verdict(trial, touched):
    """Return a final status and the reason, or None while evidence is still building."""
    before = trial["baseline"]
    runs = results(trial, touched)[:trial["min_runs"]]
    after = evidence.summary(runs)
    if memory_kill(trial, touched):
        return "reverted", "memory kill during the trial", after
    lost = after["runs"] - after["succeeded"]
    if lost > before["runs"] - before["succeeded"] + 1:
        return "reverted", "more unsuccessful runs than the whole comparison window", after
    if after["runs"] < trial["min_runs"]:
        return None
    for key in ("succeeded", "verified", "first_attempt"):
        if after[key] < before[key]:
            return "reverted", f"fewer {key.replace('_', ' ')} runs", after
    if not before.get("timings_complete") or not after["timings_complete"]:
        return "reverted", "timing evidence missing", after
    for samples, denominator, label in COVERAGE:
        if not (before[samples] or after[samples]):
            continue  # Both windows lack this optional measurement.
        if any(window[samples] != window[denominator] for window in (before, after)):
            return "reverted", f"incomplete {label} evidence", after
    if "batch" in trial["patch"] and not (before["work_samples"] and after["work_samples"]):
        return "reverted", "batch change needs verified work counts", after
    if "freshness_boost" in trial["patch"] and not (before["freshness_samples"] and after["freshness_samples"]):
        return "reverted", "priority boost needs measured freshness", after
    if before["work_samples"]:
        if after["productive"] < before["productive"]:
            return "reverted", "fewer productive runs", after
        if after["committed"] < before["committed"]:
            return "reverted", "less verified work", after
    for key, reason in COSTS:
        if before[key] is not None and after[key] > before[key]:
            return "reverted", reason, after
    if before["freshness_samples"] and after["max_late_seconds"] > before["max_late_seconds"] + 5:
        return "reverted", "longer freshness breach", after
    if before["peak_samples"] and after["peak_mib"] > before["peak_mib"] * 1.25:
        return "reverted", "higher peak memory", after
    for key in (*TIMINGS, "max_wait_seconds"):
        # Five seconds absorbs one dispatcher interval on jobs that barely wait at all.
        if after[key] > before[key] * 1.25 + 5:
            return "reverted", f"worse {key.replace('_', ' ')}", after
    better = any(after[key] > before[key] for key in ("succeeded", "verified", "first_attempt"))
    better |= any(before[key] is not None and after[key] < before[key] for key, _ in COSTS)
    better |= any(before[key] - after[key] > max(1, before[key] * 0.1) for key in TIMINGS)
    return ("kept", "measured improvement", after) if better else ("reverted", "no measured improvement", after)


def close(data, unit, status, reason, now, after=None):
    trial = data["current"][unit]
    trial.update(status=status, outcome=reason, finished_at=now)
    if after:
        trial["result"] = after
    if status not in LIVE:
        data["history"] = [*data.get("history", []), data["current"].pop(unit)][-100:]


def settle_one(data, unit, config, state, now):
    trial = data["current"][unit]
    job = config["jobs"].get(unit)
    if job is None:
        close(data, unit, "cancelled", "service left the policy", now)
    elif all(job.get(key) == value for key, value in trial["patch"].items()):
        close(data, unit, "adopted", "the installed policy now has these values", now)
    elif not applicable(unit, trial, config["jobs"]):
        close(data, unit, "cancelled", "the installed policy changed", now)
    else:
        runs = state.get(unit, {}).get("recent_runs", [])
        if trial["status"] == "kept":
            if memory_kill(trial, runs):
                close(data, unit, "reverted", "memory kill after the comparison window", now)
            return
        if decided := verdict(trial, runs):
            close(data, unit, *decided[:2], now, decided[2])
        elif now >= trial["expires_at"]:
            close(data, unit, "expired", "too few runs before the deadline", now, evidence.summary(results(trial, runs)))


def settle(directory, config, state, now):
    """Decide finished trials. Called under the queue lock with the installed policy."""
    data = read(directory)
    if not data.get("current"):
        return
    before = json.dumps(data, sort_keys=True)
    for unit in list(data["current"]):
        try:
            settle_one(data, unit, config, state, now)
        except (ArithmeticError, ValueError, KeyError, TypeError, AttributeError):
            # Returning to the installed policy is the safe answer to a trial that cannot be judged.
            data["current"].pop(unit, None)
    if json.dumps(data, sort_keys=True) != before:
        queue.save(directory / f"{FILE}.json", data)


def stop(directory, unit, now=None):
    now = int(time.time()) if now is None else now
    with queue.locked(directory):
        data = read(directory)
        if unit not in data.get("current", {}):
            raise ValueError("no trial to stop")
        close(data, unit, "stopped", "stopped by an operator", now)
        queue.save(directory / f"{FILE}.json", data)
        return data["history"][-1]


def _cli(args):
    if args.action == "list":
        result = read(args.state_dir) or {"current": {}, "history": []}
    elif args.action == "stop":
        result = stop(args.state_dir, args.unit)
    else:
        config = queue.policy(json.loads(args.config.read_text()))
        patch = {}
        for item in args.set:
            key, separator, value = item.partition("=")
            if not separator or key in patch:
                raise ValueError("use --set NAME=JSON once per setting")
            patch[key] = json.loads(value)
        result = start(args.state_dir, config, args.unit, patch, args.reason,
                       min_runs=args.min_runs, max_days=args.max_days)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


def register(commands):
    trial = commands.add_parser("trial", help="try one policy change and undo it unless it measurably helps")
    actions = trial.add_subparsers(dest="action", required=True)
    begin = actions.add_parser("start")
    begin.add_argument("unit")
    begin.add_argument("--set", action="append", required=True, metavar="NAME=JSON")
    begin.add_argument("--reason", required=True)
    begin.add_argument("--min-runs", type=int, default=10)
    begin.add_argument("--max-days", type=int, default=14)
    end = actions.add_parser("stop")
    end.add_argument("unit")
    actions.add_parser("list")
    trial.set_defaults(coordination_handler=_cli)
