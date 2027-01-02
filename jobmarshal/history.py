"""Private operator-side request cohorts and host-side daily counters."""

import subprocess
import time
from copy import deepcopy
from datetime import datetime, timedelta, timezone

from . import queue

WEEK = 7 * 86400
CLOSED = queue.TERMINAL | {"uncertain"}


def ingest(series, row, now):
    events = row.get("events", [])
    runs = series["runs"]
    cursor = series.get("cursor", 0)
    if cursor and (not events or events[-1]["sequence"] < cursor
                   or any(event["sequence"] == cursor and event["at"] != series["cursor_at"] for event in events)):
        raise ValueError("history cursor went backwards")
    for event in events:
        sequence = event["sequence"]
        if sequence <= cursor:
            continue
        gap = sequence != cursor + 1
        requested = event.get("requested_at")
        if gap:
            series["gap_at"] = now
            # Legacy transitions lack request identity. Only the current
            # request can be recovered from the queue snapshot.
            if requested is None and row.get("requested_at") is not None and row["requested_at"] <= event["at"]:
                requested = row["requested_at"]
            if not runs or runs[-1]["requested_at"] != requested:
                if runs and runs[-1]["state"] not in CLOSED:
                    # Its outcome fell out of the feed. It is no longer pending.
                    runs[-1]["partial"] = True
                series.pop("previous", None)
        cursor = sequence
        state = event["state"]
        previous = series.get("previous")
        series.update(previous=state, cursor=cursor, cursor_at=event["at"])
        if state == "idle" or state == previous:
            continue
        # A retry belongs to the original request. A manual resolution after
        # an unknown outcome is a new request and preserves the old evidence.
        if previous is None or previous == "idle" or previous in CLOSED:
            runs.append({"requested_at": requested if requested is not None else event["at"],
                         "partial": requested is None and (gap or state != "queued")})
        run = runs[-1]
        run.update(state=state, attempts=event["attempt"])
        # After rotation a repeated starting state can be a later observation.
        # Only a contiguous transition or explicit owner timestamp proves dispatch.
        if event["attempt"] == 1:
            start = event.get("first_start")
            if start is None and state == "starting" and not gap and not event.get("coalesced"):
                start = event["at"]
            if type(start) is int and run["requested_at"] <= start <= event["at"]:
                run.setdefault("first_start", start)
        if state in CLOSED:
            run["finished_at"] = event["at"]
            run["verification"] = event.get("verification")
    if runs and row.get("requested_at") is not None:
        # An upgrade or rollover can hide a request or its first dispatch.
        run = runs[-1]
        run["requested_at"] = row["requested_at"]
        run["partial"] = False
        if row.get("started_at") is not None and row.get("attempts") == 1:
            run["first_start"] = row["started_at"]
    # Retain the latest request even when idle for weeks, to preserve the cursor.
    series["runs"] = [run for run in runs[:-1] if run["requested_at"] > now - 2 * WEEK] + runs[-1:]


def cohort(runs, end):
    selected = [run for run in runs if not run["partial"] and end - WEEK < run["requested_at"] <= end]
    successes = sum(run["state"] == "succeeded" for run in selected)
    waits = [run["first_start"] - run["requested_at"] for run in selected if "first_start" in run]
    return {
        "requests": len(selected),
        "succeeded": successes,
        "verified": sum(run.get("verification") == "verified" for run in selected),
        "deferred": sum(run["state"] == "deferred" for run in selected),
        "success_fraction": successes / len(selected) if selected else None,
        "first_attempt_successes": sum(run["state"] == "succeeded" and run["attempts"] == 1 for run in selected),
        "failed": sum(run["state"] == "failed" for run in selected),
        "uncertain": sum(run["state"] == "uncertain" for run in selected),
        "outstanding": sum(run["state"] not in CLOSED for run in selected),
        "extra_attempts": sum(max(0, run["attempts"] - 1) for run in selected),
        "max_first_wait_seconds": max(waits, default=None),
    }


def daily_windows(days, now):
    """Compare two sets of seven completed UTC dates independently of event retention."""
    today = datetime.fromtimestamp(now, timezone.utc).date()
    result = {}
    fields = ("requests", "succeeded", "verified", "exit_only", "failed", "uncertain", "deferred",
              "first_attempt_successes", "attempts", "coalesced", "first_wait_seconds", "queue_deadline_misses")
    for offset, label in enumerate(("last_7_days", "previous_7_days")):
        end = today - timedelta(weeks=offset)
        start = end - timedelta(weeks=1)
        dates = [(start + timedelta(days=i)).isoformat() for i in range(7)]
        buckets = [days[date] for date in dates if date in days]
        counts = {key: sum(bucket.get(key, 0) for bucket in buckets) for key in fields}
        # A job already running at upgrade can have a recorded completion
        # without a request counter. Do not invent a denominator for it.
        consistent = all(b.get("requests", 0) >= sum(b.get(state, 0) for state in CLOSED) for b in buckets)
        requests = counts["requests"]
        result[label] = {
            "start": start.isoformat(), "end_exclusive": end.isoformat(), "days_present": len(buckets),
            "full_coverage": len(buckets) == 7 and consistent,
            **counts,
            "outstanding": requests - sum(counts[key] for key in CLOSED) if consistent else None,
            "success_fraction": counts["succeeded"] / requests if consistent and requests else None,
        }
    result["full_coverage"] = all(window["full_coverage"] for window in result.values())
    return result


def catch_up(series, job, now, read, deadline):
    """Read only up to the observed tail, even as another tick commits."""
    log_id = job["queue"].get("log_id")
    if series.get("log_id") and log_id != series["log_id"]:
        raise ValueError("decision log replaced")
    if log_id:
        series["log_id"] = log_id
    tail = job["queue"].get("events", [])
    cursor = series.get("cursor", 0)
    if not tail or cursor + 1 >= tail[0]["sequence"]:
        return
    through = tail[0]["sequence"] - 1
    while cursor < through:
        if time.monotonic() >= deadline:
            raise TimeoutError("decision catch-up budget exhausted")
        page = read(job["unit"], cursor, through)
        if log_id != page.get("log_id"):
            raise ValueError("decision log replaced")
        events = page["events"]
        if page["through"] != through or (not events and page["more"]):
            raise ValueError("invalid decision page")
        for event in events:
            if event["unit"] != job["unit"] or not cursor < event["sequence"] <= through:
                raise ValueError("unexpected decision sequence")
            cursor = event["sequence"]
        if events:
            ingest(series, {"events": events}, now)
        if not page["more"]:
            break


def observe(directory, snapshot, read_decisions=None):
    now = snapshot["checked_at"]
    deadline = time.monotonic() + 60
    with queue.locked(directory, "history") as (path, data):
        host = data.setdefault(snapshot["host"], {})
        summaries = {}
        for job in snapshot["jobs"]:
            if not job["managed"]:
                continue
            series = host.setdefault(job["unit"], {"since": now, "runs": []})
            if now < series.get("checked_at", 0):
                raise ValueError("out-of-order inventory")
            if read_decisions:
                # A failed remote page must not advance the durable observer cursor.
                working = deepcopy(series)
                try:
                    catch_up(working, job, now, read_decisions, deadline)
                except (OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError):
                    summaries[job["unit"]] = {
                        "full_coverage": False, "error": "decision history unavailable",
                        "daily_windows": daily_windows(job["queue"].get("daily", {}), now),
                    }
                    continue
                host[job["unit"]] = series = working
            ingest(series, job["queue"], now)
            series["checked_at"] = now
            runs = series["runs"]
            summaries[job["unit"]] = {
                "observed_since": series["since"],
                "daily_windows": daily_windows(job["queue"].get("daily", {}), now),
                "outstanding_seconds": max(0, now - runs[-1]["requested_at"])
                if runs and runs[-1]["state"] not in CLOSED else None,
                "gap_at": series.get("gap_at"),
                "full_coverage": max(series["since"], series.get("gap_at", 0)) <= now - 2 * WEEK,
                "last_7_days": cohort(runs, now),
                "previous_7_days": cohort(runs, now - WEEK),
            }
        queue.save(path, data)
        return summaries
