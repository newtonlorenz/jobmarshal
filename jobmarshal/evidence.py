"""Compact per-request results used by advice, incidents and policy trials."""

import json

LIMIT = 60


def load(path):
    """Read an optional tuning record. Any damage means no record, so it can never stop dispatch."""
    try:
        data = json.loads(path.read_text())
        # Whatever is accepted here is written back and printed later. Infinity or extreme nesting would fail there.
        json.dumps(data, allow_nan=False, indent=2)
        return data
    except (OSError, ValueError, RecursionError):
        return None


def bounded(value):
    """Measurements and times. A huge integer is valid JSON but breaks arithmetic."""
    return type(value) in (int, float) and abs(value) < 10**15


def track_policy(row, identity):
    """List every policy that applied to one request. Only a request with a single entry supports comparison."""
    seen = row.setdefault("policies", [])
    if not seen or seen[-1] != identity:
        row["policies"] = [*seen, identity][-4:]


def interrupted(row):
    """The attempt ended without any record of its own run, as after a reboot or an unconfirmed start."""
    return row["state"] == "uncertain" and row.get("last_run", {}).get("finished_at") != row["finished_at"]


def memory_kill(run):
    """The systemd result stays exact when the outcome itself is ambiguous."""
    return run.get("result") == "oom-kill"


def average(values):
    return round(sum(values) / len(values), 2) if values else None


def percentile(values, percentage=95):
    values = sorted(values)
    return values[(percentage * len(values) - 1) // 100] if values else None


def note_hold(row, reasons):
    """Count dispatcher checks by blocking category, without paths or timer windows."""
    held = row.setdefault("held_by", {})
    for reason in dict.fromkeys(r.split(":")[0].split(" (")[0] for r in reasons):
        if reason in held or len(held) < 8:
            held[reason] = held.get(reason, 0) + 1


def remember(row):
    """Keep one result per finished request, independent of the short event feed."""
    if row["state"] not in {"succeeded", "failed", "deferred", "uncertain"}:
        return
    run = row.get("last_run", {})
    current = run.get("finished_at") == row["finished_at"]
    entry = {"requested_at": row["requested_at"], "finished_at": row["finished_at"], "state": row["state"],
             "attempts": row["attempts"], "wait_seconds": row.get("first_wait_seconds"),
             "policies": row.get("policies", [])}
    if current:
        for key in ("result", "verification", "classification", "duration_seconds", "peak_mib"):
            if run.get(key) is not None:
                entry[key] = run[key]
    else:
        entry["classification"] = "interrupted"
    if held := row.get("held_by"):
        entry["held_by"] = max(sorted(held), key=held.get)
    row["recent_runs"] = [*row.get("recent_runs", []), entry][-LIMIT:]


def summary(runs):
    """Unfinished and unproven work stays in the denominator."""
    waits = [r["wait_seconds"] for r in runs if r.get("wait_seconds") is not None]
    durations = [r["duration_seconds"] for r in runs if r.get("duration_seconds") is not None]
    good = [r for r in runs if r["state"] == "succeeded"]
    return {
        "runs": len(runs),
        "succeeded": len(good),
        "verified": sum(r.get("verification") == "verified" for r in good),
        "first_attempt": sum(r["attempts"] == 1 for r in good),
        "mean_wait_seconds": average(waits), "p95_wait_seconds": percentile(waits),
        "mean_duration_seconds": average(durations),
        "peak_mib": max((r["peak_mib"] for r in runs if "peak_mib" in r), default=None),
    }
