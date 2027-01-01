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


def blockers(reasons):
    return dict.fromkeys(r.split(":")[0].split(" (")[0] for r in reasons)


def measure_wait(row, reasons, now):
    """Attribute each sampled interval to one blocker. Retry sleeps are separate."""
    if row["attempts"]:
        return
    if previous := row.pop("last_hold", None):
        key, since = previous
        waits = row.setdefault("wait_by_reason", {})
        if key in waits or len(waits) < 8:
            waits[key] = waits.get(key, 0) + max(0, now - since)
    if reasons:
        row["last_hold"] = [next(iter(blockers(reasons))), now]


def sample_hold(row, now, boot, resources, active):
    """Keep the latest minute of a long first wait, without a second event stream."""
    if row["attempts"]:
        return
    previous = row.get("hold_baseline", {})
    elapsed = now - previous.get("at", now)
    if previous.get("boot") == boot and 0 <= elapsed < 60:
        return
    keys = ("swap_in_pages", "swap_out_pages")
    current = {key: resources.get(key) for key in keys}
    row["hold_baseline"] = {"boot": boot, "at": now, **current}
    if now - row["requested_at"] < 60:
        return
    sample = {key: resources.get(key) for key in (
        "available_mib", "swap_free_mib", "memory_full_avg60", "cpu_some_avg60", "io_full_avg60", "load1")}
    if previous.get("boot") == boot and elapsed > 0:
        for key, value in current.items():
            first = previous.get(key)
            if type(first) is int and type(value) is int and value >= first:
                sample[key + "_per_second"] = round((value - first) / elapsed, 2)
    row["hold_sample"] = {"at": now, "active_units": sorted(active)[:8], **sample}


def note_hold(row, reasons):
    """Count dispatcher checks by blocking category, without paths or timer windows."""
    held = row.setdefault("held_by", {})
    for reason in blockers(reasons):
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
    if "coalesced" in row:
        entry["coalesced"] = row["coalesced"]
        entry["queue_deadline_missed"] = "queue_deadline_at" in row
    if current:
        for key in ("result", "verification", "classification", "duration_seconds", "peak_mib",
                    "main_duration_seconds", "completed_at", "unit_completed_at", "committed", "work_status",
                    "freshness_late_seconds"):
            if run.get(key) is not None:
                entry[key] = run[key]
    else:
        entry["classification"] = "interrupted"
    # last_run describes one attempt. Compare the whole request, including earlier retries.
    peak = max(row.get("request_peak_mib", 0), row.get("peak_mib", 0), entry.get("peak_mib", 0))
    if peak:
        entry["peak_mib"] = peak
    if row.get("hold_sample"):
        entry["hold_sample"] = row["hold_sample"]
    if row.get("wait_by_reason"):
        entry["wait_by_reason"] = row["wait_by_reason"]
    if held := row.get("held_by"):
        entry["held_by"] = max(sorted(held), key=held.get)
    row["recent_runs"] = [*row.get("recent_runs", []), entry][-LIMIT:]


def summary(runs):
    """Unfinished and unproven work stays in the denominator."""
    waits = [r["wait_seconds"] for r in runs if r.get("wait_seconds") is not None]
    durations = [r["duration_seconds"] for r in runs if r.get("duration_seconds") is not None]
    good = [r for r in runs if r["state"] == "succeeded"]
    verified = [r for r in good if r.get("verification") == "verified"]
    work = [r["committed"] for r in verified if type(r.get("committed")) is int and r["committed"] >= 0]
    late = [r["freshness_late_seconds"] for r in verified if "freshness_late_seconds" in r]
    peaks = [r["peak_mib"] for r in runs if r.get("peak_mib") is not None]
    merged = [r["coalesced"] for r in runs if "coalesced" in r]
    misses = [r["queue_deadline_missed"] for r in runs if "queue_deadline_missed" in r]
    return {
        "runs": len(runs),
        "succeeded": len(good),
        "verified": len(verified),
        "retries": sum(max(0, r["attempts"] - 1) for r in runs),
        "work_samples": len(work), "committed": sum(work) if work else None,
        "productive": sum(n > 0 for n in work) if work else None,
        "freshness_samples": len(late), "freshness_misses": sum(n > 0 for n in late) if late else None,
        "max_late_seconds": max(late, default=None),
        "coalesced_samples": len(merged), "coalesced": sum(merged) if merged else None,
        "deadline_samples": len(misses), "deadline_misses": sum(misses) if misses else None,
        "max_wait_seconds": max(waits, default=None),
        "timings_complete": len(waits) == len(durations) == len(runs),
        "first_attempt": sum(r["attempts"] == 1 for r in good),
        "mean_wait_seconds": average(waits), "p95_wait_seconds": percentile(waits),
        "mean_duration_seconds": average(durations),
        "peak_samples": len(peaks), "peak_mib": max(peaks, default=None),
    }
