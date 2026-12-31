"""Try one bounded policy change, compare it with earlier runs and undo it unless it helped.

A trial overlays the installed policy inside the dispatcher's state directory. The installed file
never changes. Removing or losing the trial record always returns the job to that file.
"""

import json
import secrets
import time

from . import evidence, queue

TUNABLE = {"priority", "memory_mib", "cpu_slots", "max_load_per_cpu", "max_memory_full_avg60",
           "min_available_mib", "retry_delay_seconds", "cooldown_seconds", "batch"}
LIVE = {"active", "kept"}
FILE = "trials"


def read(directory):
    """A damaged record must never stop dispatch. It means no trial. Writers hold the queue lock."""
    try:
        data = json.loads((directory / f"{FILE}.json").read_text())
        return data if isinstance(data, dict) and isinstance(data.get("current"), dict) else {}
    except (OSError, ValueError):
        return {}


def checked(unit, job, patch):
    if not isinstance(patch, dict) or not patch or patch.keys() - TUNABLE:
        raise ValueError("a trial may change only: " + ", ".join(sorted(TUNABLE)))
    merged = {**job, **patch}
    # Dependencies may point at other catalogue entries, which this isolated check does not know.
    queue.policy({"jobs": {unit: {**merged, "depends_on": {}}}})
    return merged


def applicable(unit, trial, jobs):
    return (unit in jobs and isinstance(trial, dict) and trial.get("status") in LIVE
            and all(jobs[unit].get(key) == value for key, value in trial["previous"].items()))


def overlay(directory, config):
    current = read(directory).get("current", {})
    jobs = dict(config["jobs"])
    for unit, trial in current.items():
        try:
            if applicable(unit, trial, jobs):
                jobs[unit] = checked(unit, jobs[unit], trial["patch"])
        except (ValueError, KeyError, TypeError, AttributeError):
            continue
    return {**config, "jobs": jobs}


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
        if current.get(unit, {}).get("status") in LIVE:
            raise ValueError("this service already has a trial. Stop it first")
        before = state.get(unit, {}).get("recent_runs", [])[-min_runs:]
        if len(before) < min_runs:
            raise ValueError(f"needs {min_runs} earlier results to compare, found {len(before)}")
        trial = {"id": secrets.token_hex(8), "unit": unit, "patch": patch, "previous": previous,
                 "reason": reason.strip()[:240], "started_at": now, "expires_at": now + max_days * 86400,
                 "min_runs": min_runs, "baseline": evidence.summary(before), "status": "active"}
        current[unit] = trial
        queue.save(directory / f"{FILE}.json", data)
        return trial


def verdict(trial, runs):
    """Return a final status and the reason, or None while evidence is still building."""
    before = trial["baseline"]
    after = evidence.summary(runs)
    if any(r.get("classification") == "oom_kill" for r in runs):
        return "reverted", "memory kill during the trial", after
    lost = after["runs"] - after["succeeded"]
    if lost > before["runs"] - before["succeeded"] + 1:
        return "reverted", "more unsuccessful runs than the whole comparison window", after
    if after["runs"] < trial["min_runs"]:
        return None
    for key in ("succeeded", "verified", "first_attempt"):
        if after[key] < before[key]:
            return "reverted", f"fewer {key.replace('_', ' ')} runs", after
    timings = ("mean_wait_seconds", "p95_wait_seconds", "mean_duration_seconds")
    if any(before[key] is None or after[key] is None for key in timings):
        return "reverted", "timing evidence missing", after
    for key in timings:
        # Five seconds absorbs one dispatcher interval on jobs that barely wait at all.
        if after[key] > before[key] * 1.25 + 5:
            return "reverted", f"worse {key.replace('_', ' ')}", after
    better = any(after[key] > before[key] for key in ("succeeded", "verified", "first_attempt"))
    better |= any(before[key] - after[key] > max(1, before[key] * 0.1) for key in timings)
    return ("kept", "measured improvement", after) if better else ("reverted", "no measured improvement", after)


def close(data, unit, status, reason, now, after=None):
    trial = data["current"][unit]
    trial.update(status=status, outcome=reason, finished_at=now)
    if after:
        trial["result"] = after
    if status not in LIVE:
        data["history"] = [*data.get("history", []), data["current"].pop(unit)][-100:]


def settle(directory, config, state, now):
    """Decide finished trials. Called under the queue lock with the installed policy."""
    data = read(directory)
    if not data.get("current"):
        return
    before = json.dumps(data, sort_keys=True)
    for unit, trial in list(data["current"].items()):
        job = config["jobs"].get(unit)
        if job is None:
            close(data, unit, "cancelled", "service left the policy", now)
        elif all(job.get(key) == value for key, value in trial["patch"].items()):
            close(data, unit, "adopted", "the installed policy now has these values", now)
        elif not applicable(unit, trial, config["jobs"]):
            close(data, unit, "cancelled", "the installed policy changed", now)
        elif trial["status"] == "active":
            runs = [r for r in state.get(unit, {}).get("recent_runs", []) if r["requested_at"] > trial["started_at"]]
            if decided := verdict(trial, runs):
                close(data, unit, *decided[:2], now, decided[2])
            elif now >= trial["expires_at"]:
                close(data, unit, "expired", "too few runs before the deadline", now, evidence.summary(runs))
    if json.dumps(data, sort_keys=True) != before:
        queue.save(directory / f"{FILE}.json", data)


def stop(directory, unit, now=None):
    now = int(time.time()) if now is None else now
    with queue.locked(directory):
        data = read(directory)
        if data.get("current", {}).get(unit, {}).get("status") not in LIVE:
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
