"""Portable job placement, workflow triage and capacity-aware CI parallelism."""

import json
import os
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from . import capacity, planning, queue, remote, systemd


def advise_ci(runs):
    """Classify evidence from gh run list. Never mutate a GitHub run."""
    latest = {}
    advice = []
    waiting = {"queued", "requested", "waiting", "pending"}
    for run in sorted(runs, key=lambda row: (row.get("createdAt", ""), row["databaseId"]), reverse=True):
        status, outcome = run.get("status"), run.get("conclusion")
        branch = run.get("headBranch")
        workflow = run.get("workflowDatabaseId") or run.get("workflowName")
        revision = run.get("headSha")
        newer = None
        if workflow and branch and revision and run.get("event") == "pull_request":
            # gh does not expose the PR identity here. Forks can reuse branch names.
            # Only advise checking supersession, never infer authority to cancel.
            newer = latest.setdefault((workflow, branch), run)
            if newer["headSha"] == revision:
                newer = None
        if status == "completed" and outcome in {"success", "neutral", "skipped"}:
            continue
        if newer and (outcome == "cancelled" or status in waiting or status == "in_progress"):
            action = "check_supersession"
            reason = f"Newer branch revision in run {newer['databaseId']}. Confirm the same PR before acting."
        elif status in {"waiting", "pending"} or outcome == "action_required":
            action, reason = "check_gate", "Check approvals and concurrency gates before allocating runners."
        elif status in waiting:
            action, reason = "check_capacity", "Check matching runner labels and free slots. Do not start a duplicate."
        elif status != "completed":
            continue
        elif outcome == "cancelled":
            action, reason = "inspect_cancellation", "Check the cancellation source and current revision before replay."
        elif outcome in {"stale", "startup_failure", "timed_out"}:
            if run.get("attempt") == 1 and revision:
                action = "review_retry"
                reason = "Verify runner fault, current SHA and replay safety before one retry. Check time limits."
            else:
                action, reason = "investigate", "Retry evidence missing or budget spent. Check the runner and logs."
        else:
            action, reason = "inspect_failure", "Inspect failing steps and test output. No automatic retry."
        advice.append({"id": run["databaseId"], "action": action, "reason": reason})
    return advice


def worker_capacity(max_workers, worker_mib, reserve_mib, *, proc=Path("/proc"),
                    cgroup=Path("/sys/fs/cgroup"), affinity=None):
    """Take the tightest visible v2 limits, including enclosing container budgets."""
    if max_workers < 1 or worker_mib < 1 or reserve_mib < 0:
        raise ValueError("use positive worker counts and memory sizes and a non-negative reserve")
    if affinity is None:
        try:
            affinity = len(os.sched_getaffinity(0))
        except (AttributeError, OSError):
            affinity = os.cpu_count() or 1
    cpus = affinity
    memory = []
    try:
        for line in (proc / "meminfo").read_text().splitlines():
            if line.startswith("MemAvailable:"):
                memory.append(int(line.split()[1]) // 1024)
    except FileNotFoundError:
        pass
    if (cgroup / "cgroup.controllers").exists():
        # A cgroup namespace can expose the container itself as the root.
        paths = (proc / "self/cgroup").read_text().splitlines()
        relative = next((p[3:] for p in paths if p.startswith("0::/")), None)
        if relative is None or ".." in Path(relative).parts:
            raise ValueError("cannot determine the runner cgroup")
        group = cgroup
        groups = [group]
        for part in Path(relative.lstrip("/")).parts:
            group = group / part
            groups.append(group)
        for group in groups:
            if not group.is_dir():
                raise ValueError("runner cgroup is unavailable")
            if (group / "cpu.max").exists():
                quota, period = (group / "cpu.max").read_text().split()
                if quota != "max":
                    if int(quota) <= 0 or int(period) <= 0:
                        raise ValueError("invalid CPU limit")
                    cpus = min(cpus, max(1, int(quota) // int(period)))
            for name in ("memory.high", "memory.max"):
                if (group / name).exists():
                    limit = (group / name).read_text().strip()
                    if limit != "max":
                        used = int((group / "memory.current").read_text())
                        memory.append(max(0, int(limit) - used) // (1024 * 1024))
    available = min(memory, default=None)
    slots = max(0, (available - reserve_mib) // worker_mib) if available is not None else 0
    return {"workers": min(max_workers, cpus, slots), "cpu_slots": cpus, "memory_slots": slots,
            "available_mib": available, "reserve_mib": reserve_mib, "worker_mib": worker_mib}


def candidate(unit, snapshot, legacy):
    jobs = {job["unit"]: job for job in snapshot["jobs"]}
    job = jobs.get(unit)
    if not job:
        return {"held": ["service missing"]}
    row = job["queue"]
    if row.get("state", "idle") not in queue.TERMINAL | {"idle"} or systemd.busy(job["systemd"]):
        return {"held": ["existing or uncertain request"], "occupied": True}
    if any(t["active"] != "inactive" for t in job["timers"]):
        return {"held": ["local timer owns this service"], "occupied": True}
    if not job["managed"]:
        return {"held": ["unmanaged service"]}
    if job["policy"].get("after_completion_seconds") or job["policy"].get("after_start_seconds"):
        return {"held": ["local recurrence owns this service"], "occupied": True}
    if row.get("paused") or not systemd.managed(job["systemd"]):
        return {"held": ["paused or incompatible service"]}
    dispatcher = "jobharbour" if legacy else "jobmarshal"
    owner = jobs.get(dispatcher + ".service", {})
    if owner.get("state") == "failed" or not any(
        timer["unit"] == dispatcher + ".timer" and timer["active"] == "active"
        for timer in owner.get("timers", [])
    ):
        return {"held": ["dispatcher unavailable"]}
    resources = snapshot["resources"]
    running = [other for other in jobs.values() if other["managed"] and other["state"] == "running"]
    active = len(running)
    shadow = job.get("shadow") or {}
    if legacy and "shadow" not in job:
        policy = job["policy"]
        units = {name: other["systemd"] for name, other in jobs.items()}
        timers = {t["unit"]: t for other in jobs.values() for t in other["timers"]}
        reasons = queue.hold(policy, resources, units)
        reasons += queue.reservations(policy, timers, snapshot["checked_at"], row.get("successful_durations", []))
        if active:
            reasons.append("another managed job is active")
        if reasons:
            return {"held": reasons}
    elif shadow.get("decision") != "eligible":
        return {"held": shadow.get("reasons") or ["eligibility not confirmed"]}
    available = resources.get("available_mib")
    if not queue.integer(available, 1, 10**12):
        return {"held": ["available memory unknown"]}
    load, cpus = resources.get("load1"), resources.get("cpu_count")
    per_cpu = load / cpus if queue.number(load, 0, 10**9) and queue.integer(cpus, 1, 10**7) else None
    # MemAvailable already excludes current usage. Reserve any unsatisfied
    # commitments using the same peak estimates as local admission.
    pending = sum(planning.pending_memory(other["policy"], other["queue"], other["systemd"])
                  for other in running if (other.get("policy") or {}).get("memory_mib"))
    required = max(job["policy"].get("min_available_mib", 0),
                   shadow.get("predicted_mib", 0) + snapshot.get("reserve_mib", 0))
    room = max(0, available - pending - required)
    total = resources.get("total_mib")
    fraction = room / total if queue.integer(total, available, 10**12) else None
    limit = snapshot.get("max_parallel", 1)
    if not queue.integer(limit, 1, 64):
        raise ValueError("invalid dispatch limit")
    pressures = {k: resources[k] for k in capacity.PRESSURES if capacity.percentage(resources.get(k))}
    return {"spare_mib": room, "spare_fraction": fraction, "managed_running": active,
            "slot_utilisation": active / limit, "load_per_cpu": per_cpu, "pressure": pressures}


def rank_candidates(candidates):
    # Never compare bytes with ratios or reward an old host for missing PSI.
    relative = all(row["spare_fraction"] is not None for row in candidates)
    common = set(capacity.PRESSURES)
    for row in candidates:
        common.intersection_update(row["pressure"])
    for row in candidates:
        room = row["spare_fraction"] if relative else row["spare_mib"]
        load = row["load_per_cpu"]
        stall = max((row["pressure"][key] for key in common), default=0) / 100
        score = room * (1 - stall) / (1 + row["slot_utilisation"] + (load if load is not None else 1))
        row["score"] = round(score, 8)


def route(unit, hosts, *, legacy=False, submit=False, request_id=None, ledger=None, transport=remote.ssh):
    """Select a single managed replica. Record intent before the only request."""
    if not queue.UNIT.fullmatch(unit) or not unit.endswith(".service") or unit.startswith("-"):
        raise ValueError("use an exact service unit")
    if not 1 <= len(hosts) <= 10 or not all(remote.HOST_ALIAS.fullmatch(h) for h in hosts):
        raise ValueError("supply one to ten SSH aliases")
    hosts = sorted(set(hosts))

    def sample(host):
        try:
            data = transport(host, "inventory", legacy=legacy)
            return {**candidate(unit, data, legacy), "checked_at": data.get("checked_at")}
        except (ValueError, KeyError, TypeError, AttributeError, OSError, subprocess.SubprocessError):
            return {"held": ["inventory unavailable"], "unknown": True}

    def plan():
        with ThreadPoolExecutor(max_workers=5) as pool:
            candidates = dict(zip(hosts, pool.map(sample, hosts)))
        # Check again against coordinator time once the slowest peer replies.
        now = int(time.time())
        for host, row in candidates.items():
            if not row.get("unknown") and not queue.integer(row["checked_at"], now - 60, now + 5):
                candidates[host] = {"held": ["missing, stale or future inventory"], "unknown": True}
        leader = None
        if not any(row.get("occupied") or row.get("unknown") for row in candidates.values()):
            eligible = [h for h in hosts if "held" not in candidates[h]]
            rank_candidates([candidates[h] for h in eligible])
            leader = max(eligible, key=lambda h: candidates[h]["score"], default=None)
        return {"unit": unit, "status": "preview" if leader else "held", "host": leader, "candidates": candidates}

    if not submit:
        return plan()
    if ledger is None or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}", request_id or ""):
        raise ValueError("--submit requires --ledger DIR and a unique --request-id")
    with queue.locked(ledger, "routes") as (path, routes):
        if request_id in routes:
            previous = routes[request_id]
            if previous["unit"] != unit:
                raise ValueError("request ID already assigned to another service")
            return {**previous, "replayed": True}
        result = plan()
        if not result["host"]:
            return result
        record = {"request_id": request_id, "unit": unit, "host": result["host"], "at": int(time.time()),
                  "status": "uncertain"}
        routes[request_id] = record
        queue.save(path, routes)
        try:
            response = transport(record["host"], "request", unit, legacy=legacy)
        except (ValueError, OSError, subprocess.SubprocessError):
            return record
        if isinstance(response, dict) and response.get("state") == "queued":
            record.update(status="queued", requested_at=response.get("requested_at"))
            queue.save(path, routes)
        return record


def _route_cli(args):
    result = route(args.unit, args.host, legacy=args.legacy_host, submit=args.submit,
                   request_id=args.request_id, ledger=args.ledger)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["status"] in {"preview", "queued"} else 1


def _workers_cli(args):
    result = worker_capacity(args.max_workers, args.worker_mib, args.reserve_mib)
    print(json.dumps(result, sort_keys=True) if args.json else result["workers"])
    return 0 if result["workers"] else 1


def register(commands):
    fleet = commands.add_parser("route", help="preview or enqueue a portable service on one allowed host")
    fleet.add_argument("unit")
    fleet.add_argument("--host", action="append", required=True, metavar="SSH_ALIAS")
    fleet.add_argument("--legacy-host", action="store_true", help="use Jobharbour 0.3 on all selected hosts")
    fleet.add_argument("--submit", action="store_true", help="send a single queue request")
    fleet.add_argument("--request-id", help="stable identity for this logical request")
    fleet.add_argument("--ledger", type=Path, help="private operator directory for durable placement receipts")
    fleet.set_defaults(coordination_handler=_route_cli)
    ci = commands.add_parser("ci-workers", help="size a parallel CI step for current Linux runner headroom")
    ci.add_argument("--max-workers", type=int, required=True)
    ci.add_argument("--worker-mib", type=int, required=True)
    ci.add_argument("--reserve-mib", type=int, default=512)
    ci.add_argument("--json", action="store_true")
    ci.set_defaults(coordination_handler=_workers_cli)
