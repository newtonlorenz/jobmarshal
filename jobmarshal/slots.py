"""Read-only accounting for explicit UTC schedule opportunities."""

from bisect import bisect_right
from collections import Counter, defaultdict
import json
from pathlib import Path
import time

from . import queue


def _second(value):
    if type(value) is not int or value < 0:
        raise ValueError("use non-negative integer UTC Unix seconds")
    return value


def _requests(unit, events, now, first_slot):
    """Distinguish multiple requests in one second and ignore repeated terminal updates."""
    runs = defaultdict(list)
    merged = []
    previous = None
    gap = False
    current = None
    for event in events:
        at = _second(event["at"])
        seq = _second(event["sequence"])
        state = event["state"]
        if event["unit"] != unit or not seq or (previous and seq <= previous):
            raise ValueError("expected ordered decisions from one service")
        if seq != (previous or 0) + 1:
            gap |= at >= first_slot
            if current and current["status"] in {"outstanding", "paused"}:
                current["status"] = "unknown"
            current = None
        previous = seq
        if at > now:
            raise ValueError("future decision timestamp")
        requested = event.get("requested_at")
        if requested is None:
            if state != "idle" and at >= first_slot:
                gap = True
            continue
        if _second(requested) > at:
            raise ValueError("decision predates request")
        if event.get("coalesced") is True:
            merged.append((at, requested))
            continue
        if state == "queued" and (not current or current["requested_at"] != requested
                                  or current["status"] not in {"outstanding", "paused"}):
            current = {"requested_at": requested, "status": "outstanding", "attempts": 0}
            runs[requested].append(current)
        if not current or current["requested_at"] != requested:
            gap |= requested >= first_slot
            continue
        if current["status"] not in {"outstanding", "paused"}:
            continue
        attempt = _second(event["attempt"])
        current["attempts"] = max(current["attempts"], attempt)
        if state == "starting" and attempt == 1:
            current.setdefault("first_wait_seconds", at - requested)
        if state in {"succeeded", "failed", "deferred", "cancelled"}:
            current["finished_at"] = at
            # The dispatcher may observe a terminal result several ticks later.
            completed = event.get("completed_at")
            first_start = requested + current.get("first_wait_seconds", 0)
            if type(completed) is int and first_start <= completed <= at:
                current["completed_at"] = completed
                settled = event.get("unit_completed_at")
                if type(settled) is int and completed <= settled <= at:
                    current["unit_completed_at"] = settled
        if state == "succeeded":
            if not attempt or "first_wait_seconds" not in current:
                current["status"] = "unknown"
                gap = True
                continue
            verification = event.get("verification")
            if verification == "verified":
                for field in ("committed", "work_status"):
                    if field in event:
                        current[field] = event[field]
            current["status"] = verification if verification in {"verified", "exit_only"} else "unverified"
        elif state in {"failed", "deferred", "uncertain", "cancelled"}:
            current["status"] = state
        elif state in {"queued", "starting", "running", "retry_wait"}:
            current["status"] = "paused" if event.get("paused") and state in {"queued", "retry_wait"} else "outstanding"
        else:
            current["status"] = "unknown"
    return runs, merged, gap


def reconcile(unit, expected, events, now, *, grace_seconds=30, submissions=None,
              exclusive=False, before=None, gap=False):
    """Join a retained stream to declared slots. Never infer a coalesced trigger."""
    _second(now)
    _second(grace_seconds)
    if not isinstance(expected, list) or not expected or [_second(t) for t in expected] != sorted(set(expected)):
        raise ValueError("expected must be a non-empty, increasing list of distinct UTC timestamps")
    if before is not None and (not exclusive or _second(before) <= expected[-1]):
        raise ValueError("before must follow the final exclusive slot")
    if submissions is not None and (exclusive or not isinstance(submissions, list)):
        raise ValueError("supply either a submission list or exclusive schedule mode")
    runs, merged, incomplete = _requests(unit, events, now, expected[0])
    gap = gap or incomplete
    evidence = {}
    measurements = {}
    seen = set()
    allowed = set(expected)
    for item in submissions or []:
        slot = _second(item["slot"])
        status = item["status"]
        if slot not in allowed or slot in evidence or slot > now or item["unit"] != unit:
            raise ValueError("duplicate or unrelated submission")
        measurements[slot] = {}
        for field, cap in (("cost_usd", 10**12), ("memory_full_avg60", 100)):
            if field in item:
                if not queue.number(item[field], 0, cap):
                    raise ValueError(f"invalid {field}")
                measurements[slot][field] = item[field]
        if status == "submitted":
            request = _second(item["requested_at"])
            if not slot <= request <= now or request in seen:
                raise ValueError("invalid or reused submission time")
            seen.add(request)
            evidence[slot] = [request]
        elif status in {"missing", "coalesced", "cancelled", "paused", "deferred"}:
            evidence[slot] = status
        else:
            raise ValueError("unknown submission status")
    if exclusive:
        for request in runs:
            index = bisect_right(expected, request) - 1
            if index >= 0 and (before is None or request < before):
                evidence.setdefault(expected[index], []).append(request)

        for submitted, owner in merged:
            index = bisect_right(expected, submitted) - 1
            if index >= 0 and (before is None or submitted < before):
                slot = expected[index]
                # Multiple submissions in one slot violate exclusive attribution.
                if slot in evidence:
                    evidence[slot] = "unknown"
                    measurements.pop(slot, None)
                else:
                    evidence[slot] = "coalesced"
                    measurements[slot] = {"coalesced_at": submitted, "owner_requested_at": owner}

    rows = []
    for slot in expected:
        match = evidence.get(slot)
        row = {"slot": slot, **measurements.get(slot, {})}
        if slot > now:
            status = "future"
        elif match is None or match == "missing":
            if now <= slot + grace_seconds:
                status = "pending"
            else:
                status = "missing" if match or (exclusive and not gap) else "unknown"
        elif isinstance(match, str):
            status = match
        elif len(match) != 1 or len(runs[match[0]]) != 1:
            status = "unknown"
        else:
            row.update(runs[match[0]][0])
            status = row["status"]
            row["submission_delay_seconds"] = match[0] - slot
            row["late"] = match[0] - slot > grace_seconds
            if "finished_at" in row:
                row["completion_delay_seconds"] = row["finished_at"] - slot
            if "completed_at" in row:
                row["exit_delay_seconds"] = row["completed_at"] - slot
                if "unit_completed_at" in row:
                    row["unit_delay_seconds"] = row["unit_completed_at"] - slot
                row["observation_lag_seconds"] = row["finished_at"] - row.get("unit_completed_at", row["completed_at"])
            row["retries"] = max(0, row["attempts"] - 1)
        rows.append({**row, "status": status})
    counts = Counter(row["status"] for row in rows)
    due = len(rows) - counts["future"] - counts["pending"]
    return {"unit": unit, "checked_at": now, "grace_seconds": grace_seconds, "slots": rows, "counts": dict(counts),
            "coverage_partial": bool(gap or counts["unknown"]), "decided_slots": due,
            "verified_fraction": counts["verified"] / due if due else None,
            "late": sum(row.get("late", False) for row in rows),
            "retries": sum(row.get("retries", 0) for row in rows)}


def _cli(args):
    expected = json.loads(args.expected.read_text())
    submissions = json.loads(args.submissions.read_text()) if args.submissions else None
    page = queue.decisions(args.state_dir, args.unit, limit=1024)
    events = page["events"]
    through, log_id = page["through"], page["log_id"]
    while page["more"]:
        page = queue.decisions(args.state_dir, args.unit, events[-1]["sequence"], through, 1024)
        if page["log_id"] != log_id:
            raise ValueError("decision log changed during assessment")
        events.extend(page["events"])
    if through and (not events or events[-1]["sequence"] != through):
        raise ValueError("incomplete decision stream")
    result = reconcile(args.unit, expected, events, int(time.time()), grace_seconds=args.grace_seconds,
                       submissions=submissions, exclusive=args.exclusive, before=args.before)
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


def register(commands):
    command = commands.add_parser("slots", help="compare explicit scheduled times with retained decisions")
    command.add_argument("unit")
    command.add_argument("--expected", type=Path, required=True, help="JSON array of UTC Unix seconds")
    source = command.add_mutually_exclusive_group(required=True)
    source.add_argument("--submissions", type=Path, help="independent trigger receipts as JSON")
    source.add_argument("--exclusive", action="store_true", help="one schedule, no manual or merged submissions")
    command.add_argument("--grace-seconds", type=int, default=30)
    command.add_argument("--before", type=int, help="first excluded request time for a historical exclusive window")
    command.set_defaults(coordination_handler=_cli)
