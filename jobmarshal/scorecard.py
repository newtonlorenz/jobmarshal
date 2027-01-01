"""Read-only comparisons of matched schedule windows."""

from collections import Counter
import json
import math
from pathlib import Path

from . import queue


def mean(values):
    return math.fsum(values) / len(values) if values else None


def percentile(values, percentage):
    """Nearest rank, including small samples. No observations means unknown."""
    if not values:
        return None
    return sorted(values)[math.ceil(len(values) * percentage / 100) - 1]


def index(reports):
    if isinstance(reports, dict):
        reports = [reports]
    if not isinstance(reports, list) or not reports:
        raise ValueError("supply a slot report or a non-empty list of reports")
    result = {}
    for report in reports:
        if not isinstance(report, dict) or not queue.unit_list([report.get("unit")]):
            raise ValueError("each slot report must identify its unit")
        host = report.get("host", "")
        if not isinstance(host, str):
            raise ValueError("invalid host")
        key = host, report["unit"]
        if key in result:
            raise ValueError("duplicate host and unit in one window")
        result[key] = report
    return result


def measures(rows, field, maximum=10**12):
    values = []
    for row in rows:
        value = row.get(field)
        if value is not None:
            if not queue.number(value, 0, maximum):
                raise ValueError(f"invalid {field}")
            values.append(value)
    return values


def summarise(report):
    """Keep unknown evidence out of observed distributions and visible in gaps."""
    rows = report["slots"]
    if not isinstance(rows, list) or not rows or not all(isinstance(row, dict) for row in rows):
        raise ValueError("supply a non-empty slot list")
    times = [row["slot"] for row in rows]
    if (any(type(slot) is not int or slot < 0 for slot in times)
            or times != sorted(set(times))):
        raise ValueError("expected ordered, distinct UTC slot timestamps")
    if any(not isinstance(row.get("status"), str) for row in rows):
        raise ValueError("missing slot status")
    counts = Counter(row["status"] for row in rows)
    gaps = []
    if report.get("coverage_partial") is not False:
        gaps.append("partial_history")
    if set(counts) - {"verified", "exit_only", "unverified", "failed", "missing", "deferred",
                      "cancelled", "coalesced"}:
        gaps.append("unresolved_slots")
    if counts["exit_only"] or counts["unverified"]:
        gaps.append("unverified_outputs")

    # A verified empty scan is a valid outcome, but delivers no units of work.
    committed = []
    productive = no_work = 0
    for row in rows:
        amount = row.get("committed")
        if amount is None:
            continue
        if type(amount) is not int or amount < 0:
            raise ValueError("committed must be a non-negative integer")
        committed.append(amount)
        if row["status"] == "verified":
            work = row.get("work_status")
            if work == "no_work" and amount == 0:
                no_work += 1
            elif work in (None, "complete") and amount > 0:
                productive += 1
            else:
                raise ValueError("inconsistent verified work evidence")
    volume = sum(committed) if len(committed) == len(rows) else None
    if volume is None:
        gaps.append("incomplete_committed")

    runs = [r for r in rows if "requested_at" in r]
    if any(r["status"] in {"verified", "exit_only", "unverified", "failed"}
           and "requested_at" not in r for r in rows):
        gaps.append("missing_request")
    for run in runs:
        if (type(run["requested_at"]) is not int or run["requested_at"] < run["slot"]
                or type(run.get("attempts")) is not int or run["attempts"] < 0
                or type(run.get("late")) is not bool):
            raise ValueError("invalid request evidence")
        if not run["attempts"] and run["status"] == "verified":
            raise ValueError("verified output without an attempt")
    if len({r["requested_at"] for r in runs}) != len(runs):
        raise ValueError("one request cannot fulfil multiple slots")
    waits = measures([r for r in runs if r["attempts"]], "first_wait_seconds")
    completion = measures(runs, "completion_delay_seconds")
    exits = measures(runs, "exit_delay_seconds")
    unit_delays = measures(runs, "unit_delay_seconds")
    if len(unit_delays) != len(runs) and any("unit_delay_seconds" in run for run in runs):
        gaps.append("incomplete_unit_delay")
    costs = measures(rows, "cost_usd")
    pressure = measures(rows, "memory_full_avg60", 100)
    for field, measured, expected in (
        ("queue_wait", len(waits), sum(r["attempts"] > 0 for r in runs)),
        ("service_exit", len(exits), len(runs)),
        ("completion_delay", len(completion), len(runs)),
        ("cost", len(costs), len(rows)),
        ("pressure", len(pressure), len(rows)),
    ):
        if measured != expected:
            gaps.append("incomplete_" + field)
    for run in runs:
        delay, wait = run.get("completion_delay_seconds"), run.get("first_wait_seconds")
        exit_delay = run.get("exit_delay_seconds")
        if exit_delay is not None and (exit_delay < run["requested_at"] - run["slot"] + (wait or 0)
                                       or (delay is not None and exit_delay > delay)):
            raise ValueError("exit outside the observed execution window")
        unit_delay = run.get("unit_delay_seconds")
        if unit_delay is not None and (unit_delay < run["requested_at"] - run["slot"] + (wait or 0)
                                       or (exit_delay is not None and unit_delay < exit_delay)
                                       or (delay is not None and unit_delay > delay)):
            raise ValueError("unit completion outside the observed execution window")
        if delay is not None and delay < run["requested_at"] - run["slot"] + (wait or 0):
            raise ValueError("completion predates request or first start")
    spend = math.fsum(costs) if len(costs) == len(rows) else None
    verified = counts["verified"]
    return {
        "expected": len(rows), "counts": dict(counts), "requests": len(runs),
        "verified_per_slot": verified / len(rows),
        "productive_verified": productive, "verified_no_work": no_work, "committed": volume,
        "usd_per_committed": spend / volume if volume and spend is not None else None,
        "first_attempt_verified": sum(r["status"] == "verified" and r["attempts"] == 1 for r in runs),
        "late": sum(r["late"] for r in runs),
        "retries": sum(max(0, r["attempts"] - 1) for r in runs),
        "wait_samples": len(waits), "wait_mean_seconds": mean(waits),
        "wait_p50_seconds": percentile(waits, 50), "wait_p95_seconds": percentile(waits, 95),
        "exit_samples": len(exits),
        "exit_mean_seconds": mean(exits),
        "exit_p95_seconds": percentile(exits, 95),
        "unit_samples": len(unit_delays), "unit_mean_seconds": mean(unit_delays),
        "unit_p95_seconds": percentile(unit_delays, 95),
        "completion_samples": len(completion), "completion_mean_seconds": mean(completion),
        "completion_p95_seconds": percentile(completion, 95),
        "cost_usd": spend, "usd_per_verified": spend / verified if verified and spend is not None else None,
        "max_memory_full_avg60": max(pressure, default=None), "gaps": gaps,
    }


def compare(before, after):
    """Pair by host and unit. Only report an observed gain for matched, closed windows."""
    previous, current = index(before), index(after)
    results = []
    for host, unit in sorted(previous.keys() | current.keys()):
        old, new = previous.get((host, unit)), current.get((host, unit))
        a, b = summarise(old) if old else None, summarise(new) if new else None
        row = {"host": host, "unit": unit, "before": a, "after": b, "regressions": []}
        results.append(row)
        if not old or not new:
            row.update(verdict="incomplete", advice="Collect both windows for this job and host.")
            continue
        left = [r["slot"] for r in old["slots"]]
        right = [r["slot"] for r in new["slots"]]
        offset = right[0] - left[0]
        if (right[0] <= left[-1] or right != [t + offset for t in left]
                or old.get("grace_seconds") != new.get("grace_seconds")
                or old.get("workload") != new.get("workload")):
            row.update(verdict="unmatched", advice="Match schedule, workload and grace period across distinct windows.")
            continue
        # Legacy reports have no unit transition. Never substitute the main
        # exit or dispatcher observation for a missing full service finish.
        for side, other in ((a, b), (b, a)):
            if (other["unit_samples"] and side["requests"] and not side["unit_samples"]
                    and "incomplete_unit_delay" not in side["gaps"]):
                side["gaps"].append("incomplete_unit_delay")
        regressions = row["regressions"]
        if a["committed"] is not None and b["committed"] is not None:
            if b["committed"] < a["committed"]:
                regressions.append("committed")
            if b["productive_verified"] < a["productive_verified"]:
                regressions.append("productive_verified")
        if b["verified_per_slot"] < a["verified_per_slot"]:
            regressions.append("verified_per_slot")
        if b["first_attempt_verified"] < a["first_attempt_verified"]:
            regressions.append("first_attempt_verified")
        for field in ("missing", "cancelled", "deferred", "coalesced", "failed"):
            if b["counts"].get(field, 0) > a["counts"].get(field, 0):
                regressions.append(field)
        for field in ("late", "retries", "wait_mean_seconds", "wait_p50_seconds", "wait_p95_seconds",
                      "completion_mean_seconds", "completion_p95_seconds", "exit_mean_seconds",
                      "exit_p95_seconds", "unit_mean_seconds", "unit_p95_seconds",
                      "cost_usd", "usd_per_verified", "usd_per_committed",
                      "max_memory_full_avg60"):
            if a[field] is not None and b[field] is not None and b[field] > a[field]:
                regressions.append(field)
        if a["gaps"] or b["gaps"]:
            row.update(verdict="incomplete", advice="Hold expansion. Check the gaps before acting on the comparison.")
        elif regressions:
            row.update(verdict="regression", advice="Hold expansion. Review the last change against the affected slots.")
        elif b["verified_per_slot"] > a["verified_per_slot"] and not a["wait_samples"]:
            row.update(verdict="incomplete", advice="No baseline starts. Collect timing evidence before expansion.")
        elif b["verified_per_slot"] > a["verified_per_slot"] and b["productive_verified"] > a["productive_verified"]:
            row.update(verdict="observed_gain", advice="Repeat on one comparable window before wider adoption.")
        else:
            row.update(verdict="unchanged", advice="Keep the current policy and continue observation.")
    return {"jobs": results}


def _cli(args):
    result = compare(json.loads(args.before.read_text()), json.loads(args.after.read_text()))
    print(json.dumps(result, indent=2, sort_keys=True, allow_nan=False))
    return 0


def register(commands):
    cli = commands.add_parser("scorecard", help="compare two windows of scheduled job outcomes")
    cli.add_argument("before", type=Path)
    cli.add_argument("after", type=Path)
    cli.set_defaults(coordination_handler=_cli)
