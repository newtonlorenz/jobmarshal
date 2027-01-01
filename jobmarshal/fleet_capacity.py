"""Read-only budgets for one wave of portable work on an inventory snapshot."""

from . import planning, queue, systemd


def demand(job):
    """Use the host's estimate, never less than its installed or learned reservation."""
    policy, row, shadow = job.get("policy"), job.get("queue"), job.get("shadow", {})
    if not all(isinstance(part, dict) for part in (policy, row, shadow)):
        raise ValueError("missing job policy or state")
    memory = policy.get("memory_mib", 0)
    prediction = shadow.get("predicted_mib", 0)
    cpus = policy.get("cpu_slots")
    minimum = policy.get("min_available_mib")
    if (not queue.integer(memory, 0, 10**9) or not queue.integer(prediction, 0, 10**12)
            or not queue.integer(cpus, 0, 65536) or not queue.integer(minimum, 0, 10**9)):
        raise ValueError("invalid job resource demand")
    if memory:
        peaks = row.get("recent_peaks", [])
        if not isinstance(peaks, list) or not all(queue.integer(n, 0, 10**12) for n in peaks):
            raise ValueError("invalid memory history")
        memory = planning.estimate(policy, row)
    memory = max(memory, prediction)
    if not queue.integer(memory, 1, 10**12):
        raise ValueError("unknown job memory demand")
    return {"memory_mib": memory, "min_available_mib": minimum, "cpu_slots": max(1, cpus)}


def conflicts(job, other_job):
    """A pair must be safe in either start order, even with asymmetric policies."""
    left, right = job["policy"], other_job["policy"]
    if left["lane"] == right["lane"] or set(left["locks"]).intersection(right["locks"]):
        return True
    for policy, peer in ((left, other_job), (right, job)):
        name = peer["unit"]
        if name in policy["block_units"] or name in policy["depends_on"]:
            return True
        timers = {t["unit"] for t in peer["timers"]}
        if any(timer in timers or planning.timer_target(timer, {}) == name for timer in policy["reserve_before"]):
            return True
    return False


def running(job):
    return (job["queue"].get("state") in queue.RUNNING or job["state"] == "running"
            or systemd.busy(job["systemd"]))


def active_conflicts(job, jobs):
    # The final unit read can reveal a start after the host computed its shadow decision.
    reasons = []
    for name, peer in jobs.items():
        if peer["managed"] and running(peer) and conflicts(job, peer):
            reasons.append(f"conflicts with active service: {name}")
        elif name in job["policy"]["block_units"] and running(peer):
            reasons.append(f"protected unit: {name}")
    return reasons


def dependency_holds(job, jobs, start):
    """The snapshot can be fresh while a prerequisite has expired."""
    policy = job["policy"]
    reasons = []
    if policy.get("upstream_receipt") is not None:
        # Inventory includes the path and policy, but no receipt expiry.
        reasons.append("upstream validity at projected start unknown")
    for unit, age in policy["depends_on"].items():
        prior = jobs.get(unit, {})
        row = prior.get("queue", {})
        stamp = row.get("last_run", {}).get("completed_at")
        if (row.get("state") != "succeeded" or prior.get("state") == "running"
                or not queue.integer(stamp, start - age, start) or systemd.busy(prior["systemd"])):
            reasons.append(f"needs recent success at projected start: {unit}")
    return reasons


def due(job, now):
    return any(t.get("active") == "active" and queue.integer(t.get("next"), 1, now * 10**6)
               for t in job["timers"])


def reservations(job, snapshot, now, seconds):
    """Recheck protected triggers at the projected start, after transfer."""
    policy = job["policy"]
    if any(other["managed"] and due(other, now) for other in snapshot["jobs"]):
        return ["local timer due before projected start"]
    if not policy["reserve_before"]:
        return []
    timers = {t["unit"]: t for peer in snapshot["jobs"] for t in peer["timers"]}
    windows = {name: max(window, seconds) for name, window in policy["reserve_before"].items()}
    return queue.reservations({"reserve_before": windows}, timers, now, job["queue"].get("successful_durations", []))


def capacity(snapshot, now):
    """Respect the current adaptive ceiling. Do not trade local backlog for fleet throughput."""
    unavailable = {"slots": 0, "available_mib": 0, "reserve_mib": 0, "cpu_slots": 0}
    try:
        resources = snapshot["resources"]
        available, cpus = resources["available_mib"], resources["cpu_count"]
        parallel, reserve = snapshot["max_parallel"], snapshot["reserve_mib"]
        if (not queue.integer(available, 0, 10**12) or not queue.integer(cpus, 1, 10**7)
                or not queue.integer(parallel, 1, 64) or not queue.integer(reserve, 0, 10**9)
                or not isinstance(snapshot["jobs"], list)):
            raise ValueError("invalid host budget")
        total = resources.get("total_mib")
        if total is not None and not queue.integer(total, available, 10**12):
            raise ValueError("inconsistent host memory")

        held = []
        active = pending = used = 0
        for job in snapshot["jobs"]:
            row = job["queue"]
            state = row.get("state", "idle")
            if state not in queue.TERMINAL | queue.RUNNING | {"idle"}:
                # This includes paused requests, backoff and unresolved dispatch.
                held.append("outstanding local request")
                continue
            if type(job["managed"]) is not bool:
                raise ValueError("unknown job ownership")
            if not job["managed"]:
                if state in queue.RUNNING:
                    held.append("removed service still in flight")
                continue
            # A trigger can become due while the coordinator waits for slower peers.
            if due(job, now):
                held.append("local timer already due")
            if running(job):
                need = demand(job)
                active += 1
                used += need["cpu_slots"]
                # MemAvailable already excludes what the process has allocated.
                current = planning.mib(job["systemd"].get("MemoryCurrent"))
                pending += max(0, need["memory_mib"] - current)
    except (AttributeError, KeyError, TypeError, ValueError):
        return {**unavailable, "held": ["missing or invalid host budget or running job demand"]}

    if active >= parallel:
        held.append("no free dispatcher slots")
    if used >= cpus:
        held.append("no free CPU slots")
    if pending + reserve >= available:
        held.append("no spare memory after reservations")
    return {"slots": max(0, parallel - active), "available_mib": max(0, available - pending),
            "cpu_slots": max(0, cpus - used), "reserve_mib": reserve, "pending_mib": pending,
            "held": list(dict.fromkeys(held))}
