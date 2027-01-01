"""Plan one concurrent wave of portable services. No submission or host mutation."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import time

from . import coordination, evidence, fleet_capacity, fleet_solver, queue, remote, systemd


def validate(spec):
    requests = spec.get("requests") if isinstance(spec, dict) else None
    if not isinstance(requests, list) or not 1 <= len(requests) <= 64 or set(spec) != {"requests"}:
        raise ValueError("supply 1..64 requests")
    units = set()
    hosts = set()
    for item in requests:
        if not isinstance(item, dict) or item.keys() - {"unit", "priority", "deadline_seconds", "hosts"}:
            raise ValueError("invalid fleet request")
        unit = item.get("unit")
        if (not queue.unit_list([unit]) or not unit.endswith(".service") or unit.startswith("-")
                or unit in units or not queue.integer(item.get("priority", 50), 0, 100)
                or ("deadline_seconds" in item and not queue.integer(item["deadline_seconds"], 1, 31536000))):
            raise ValueError("use unique service names, priority 0..100 and positive deadlines")
        units.add(unit)
        options = item.get("hosts")
        if not isinstance(options, dict) or not options:
            raise ValueError("each request needs explicit host options")
        for host, cost in options.items():
            if (not isinstance(host, str) or not remote.HOST_ALIAS.fullmatch(host)
                    or not isinstance(cost, dict) or cost.keys() - {"seconds", "transfer_seconds"}
                    or not queue.integer(cost.get("transfer_seconds"), 0, 604800)
                    or ("seconds" in cost and not queue.integer(cost["seconds"], 1, 604800))):
                raise ValueError("supply host aliases and bounded integer run and transfer times")
            hosts.add(host)
    if len(hosts) > 10:
        raise ValueError("supply at most ten hosts")
    return hosts


def runtime(job, cost):
    """Use recent verified full-unit durations from this replica, with an explicit cold start estimate."""
    samples = [run["duration_seconds"] for run in job["queue"].get("recent_runs", [])[-8:]
               if run.get("state") == "succeeded" and run.get("verification") == "verified"
               and queue.integer(run.get("duration_seconds"), 0, 31536000)]
    if len(samples) >= 3:
        return max(1, evidence.percentile(samples, 75)), len(samples)
    return cost.get("seconds"), 0


def catalogue(snapshots, now):
    names, jobs = set(), {}
    for host, snapshot in snapshots.items():
        name = snapshot.get("host")
        if not isinstance(name, str) or not name.strip() or name.casefold() in names:
            raise ValueError("missing or duplicate host identity")
        names.add(name.casefold())
        if not queue.integer(snapshot.get("checked_at"), now - 60, now + 5):
            raise ValueError("missing, stale or future inventory")
        rows = snapshot["jobs"]
        if not isinstance(rows, list) or not rows:
            raise ValueError("empty inventory")
        jobs[host] = {row["unit"]: row for row in rows}
        if len(jobs[host]) != len(rows):
            raise ValueError("multiple entries for one unit")
    return jobs


def owner(job):
    """An existing owner anywhere in the observed fleet vetoes even a different destination."""
    row = job["queue"]
    if (row.get("state", "idle") not in queue.TERMINAL | {"idle"}
            or job["state"] == "running" or systemd.busy(job["systemd"])):
        return "existing or uncertain request"
    if any(t["active"] != "inactive" for t in job["timers"]):
        return "local timer owns this service"
    if row.get("paused"):
        return "operator pause"
    if job["managed"]:
        policy = job["policy"]
        if policy["after_completion_seconds"] or policy["after_start_seconds"]:
            return "local recurrence owns this service"
    return None


def prepare(item, snapshots, jobs, budgets, now, legacy):
    unit = item["unit"]
    candidates, held = {}, {}
    request = {"unit": unit, "priority": item.get("priority", 50), "deadline_seconds": item.get("deadline_seconds"),
               "candidates": candidates, "held": held}
    for host, rows in jobs.items():
        if unit in rows:
            if reason := owner(rows[unit]):
                held[host] = [reason]
    if held:
        return request

    ranks = {}
    for host, cost in sorted(item["hosts"].items()):
        if budgets[host]["held"]:
            held[host] = budgets[host]["held"]
            continue
        snapshot = snapshots[host]
        job = jobs[host].get(unit)
        if not job or not job.get("shadow"):
            held[host] = ["service or local admission forecast missing"]
            continue
        rank = coordination.candidate(unit, snapshot, legacy)
        if "held" in rank:
            held[host] = rank["held"]
            continue
        try:
            need = fleet_capacity.demand(job)
        except ValueError as exc:
            held[host] = [str(exc)]
            continue
        seconds, samples = runtime(job, cost)
        if seconds is None:
            held[host] = ["insufficient verified history and no runtime estimate"]
            continue
        start = now + cost["transfer_seconds"]
        reasons = fleet_capacity.active_conflicts(job, jobs[host])
        reasons.extend(fleet_capacity.dependency_holds(job, jobs[host], start))
        reasons.extend(fleet_capacity.reservations(job, snapshot, start, seconds))
        if reasons:
            held[host] = reasons
            continue
        candidates[host] = {**need, "seconds": seconds, "transfer_seconds": cost["transfer_seconds"],
                            "verified_samples": samples, "conflicts": []}
        ranks[host] = rank
    coordination.rank_candidates(list(ranks.values()))
    # Rank within a replica set. Older hosts may report bytes rather than fractions.
    best = max((rank["score"] for rank in ranks.values()), default=0)
    for host, rank in ranks.items():
        candidates[host]["score"] = round(rank["score"] / best, 8) if best else 0
    return request


def forecast(requests, assignments, budgets):
    """Show residual capacity and explain which constraint prevents another placement."""
    hosts = {host: {"slots": row["slots"], "cpu_slots": row["cpu_slots"],
                    "available_mib": row["available_mib"], "reserve_mib": row["reserve_mib"],
                    "units": []} for host, row in budgets.items()}
    for request in requests:
        host = assignments.get(request["unit"])
        if not host:
            continue
        need = request["candidates"][host]
        row = hosts[host]
        row["units"].append(request["unit"])
        row["slots"] -= 1
        row["cpu_slots"] -= need["cpu_slots"]
        row["available_mib"] -= need["memory_mib"]
        row["reserve_mib"] = max(row["reserve_mib"], need["min_available_mib"] - need["memory_mib"])
        request["finish_seconds"] = need["seconds"] + need["transfer_seconds"]
        if request["deadline_seconds"] is not None:
            request["slack_seconds"] = request["deadline_seconds"] - request["finish_seconds"]
    for request in requests:
        if request["unit"] in assignments:
            continue
        for host, need in request["candidates"].items():
            row = hosts[host]
            reasons = []
            if not row["slots"]:
                reasons.append("dispatcher slots allocated")
            if row["cpu_slots"] < need["cpu_slots"]:
                reasons.append("insufficient CPU slots")
            if row["available_mib"] < max(need["min_available_mib"], row["reserve_mib"] + need["memory_mib"]):
                reasons.append("insufficient memory after reservations")
            reasons.extend(f"conflicts with {u}" for u in row["units"] if u in need["conflicts"])
            request["held"][host] = reasons or ["outside selected wave"]
    return hosts


def plan(spec, snapshots, now, *, legacy=False):
    """Evaluate every host at the same instant, including hosts excluded from an individual request."""
    hosts = validate(spec)
    unavailable = {"status": "held", "assignments": {}, "checked_at": now, "advisory": True}
    if not isinstance(snapshots, dict) or not hosts <= snapshots.keys() or len(snapshots) > 10:
        return {**unavailable, "reason": "missing inventory or too many hosts"}
    try:
        jobs = catalogue(snapshots, now)
        budgets = {host: fleet_capacity.capacity(snapshot, now) for host, snapshot in snapshots.items()}
        requests = [prepare(item, snapshots, jobs, budgets, now, legacy) for item in spec["requests"]]
        for index, request in enumerate(requests):
            for other in requests[:index]:
                for host in sorted(request["candidates"].keys() & other["candidates"].keys()):
                    first, second = request["unit"], other["unit"]
                    if fleet_capacity.conflicts(jobs[host][first], jobs[host][second]):
                        request["candidates"][host]["conflicts"].append(second)
                        other["candidates"][host]["conflicts"].append(first)
    except (AttributeError, TypeError, KeyError, ValueError, ArithmeticError):
        return {**unavailable, "reason": "incomplete, stale or inconsistent fleet inventory"}

    chosen, greedy = fleet_solver.solve(requests, budgets)
    remaining = forecast(requests, chosen, budgets)
    return {"status": "preview" if len(chosen) == len(requests) else "partial" if chosen else "held",
            "checked_at": now, "advisory": True, "capacity": budgets, "remaining": remaining,
            "requests": requests,
            "assignments": chosen, "metrics": fleet_solver.metrics(requests, chosen),
            "baseline": {"assignments": greedy, "metrics": fleet_solver.metrics(requests, greedy)}}


def collect(spec, hosts, *, legacy=False, transport=remote.ssh):
    """Only operator-provided aliases may open connections. A file cannot add a destination."""
    if (not 1 <= len(hosts) <= 10 or len(set(hosts)) != len(hosts)
            or not all(remote.HOST_ALIAS.fullmatch(h) for h in hosts) or not validate(spec) <= set(hosts)):
        raise ValueError("list every allowed host once using --host")

    def read(host):
        try:
            return transport(host, "inventory", legacy=legacy)
        except (OSError, ValueError, subprocess.SubprocessError):
            return None

    with ThreadPoolExecutor(max_workers=5) as pool:
        snapshots = dict(zip(hosts, pool.map(read, hosts)))
    return plan(spec, snapshots, int(time.time()), legacy=legacy)


def unique_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON field in fleet input")
    return obj


def run(args):
    spec = json.loads(args.manifest.read_text(), object_pairs_hook=unique_fields)
    if args.replay:
        data = json.loads(args.replay.read_text(), object_pairs_hook=unique_fields)
        if not queue.integer(data["as_of"], 1, 2**63 - 1):
            raise ValueError("invalid replay time")
        result = plan(spec, data["snapshots"], data["as_of"], legacy=args.legacy_host)
        result["replay"] = True
    else:
        result = collect(spec, args.host, legacy=args.legacy_host)
    print(json.dumps(result, indent=2, sort_keys=True, allow_nan=False))
    return 0 if result["status"] == "preview" else 1


def register(commands):
    command = commands.add_parser("fleet-plan", help="preview a joint placement without submitting work")
    command.add_argument("manifest", type=Path)
    source = command.add_mutually_exclusive_group(required=True)
    source.add_argument("--host", action="append", metavar="SSH_ALIAS")
    source.add_argument("--replay", type=Path, help="offline JSON with as_of and snapshots by alias")
    command.add_argument("--legacy-host", action="store_true", help="use jobharbour names on all hosts")
    command.set_defaults(coordination_handler=run)
