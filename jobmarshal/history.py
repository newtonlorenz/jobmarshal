"""Private operator-side request cohorts from the bounded transition feed."""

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
        if sequence != cursor + 1:
            series["gap_at"] = now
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
            runs.append({"requested_at": event["at"], "partial": state != "queued"})
        run = runs[-1]
        run.update(state=state, attempts=event["attempt"])
        if state in queue.RUNNING:
            run.setdefault("first_start", event["at"])
        if state in CLOSED:
            run["finished_at"] = event["at"]
            run["verification"] = event.get("verification")
    if runs and runs[-1]["partial"] and row.get("requested_at") is not None:
        # A pilot upgraded while in flight can have a start but no queue event.
        run = runs[-1]
        run["requested_at"] = row["requested_at"]
        if row.get("started_at") and row["attempts"] == 1:
            run["first_start"] = row["started_at"]
        run["partial"] = False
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


def observe(directory, snapshot):
    now = snapshot["checked_at"]
    with queue.locked(directory, "history") as (path, data):
        host = data.setdefault(snapshot["host"], {})
        summaries = {}
        for job in snapshot["jobs"]:
            if not job["managed"]:
                continue
            series = host.setdefault(job["unit"], {"since": now, "runs": []})
            if now < series.get("checked_at", 0):
                raise ValueError("out-of-order inventory")
            ingest(series, job["queue"], now)
            series["checked_at"] = now
            runs = series["runs"]
            summaries[job["unit"]] = {
                "observed_since": series["since"],
                "outstanding_seconds": max(0, now - runs[-1]["requested_at"])
                if runs and runs[-1]["state"] not in CLOSED else None,
                "gap_at": series.get("gap_at"),
                "full_coverage": max(series["since"], series.get("gap_at", 0)) <= now - 2 * WEEK,
                "last_7_days": cohort(runs, now),
                "previous_7_days": cohort(runs, now - WEEK),
            }
        queue.save(path, data)
        return summaries
