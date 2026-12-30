"""One admission model for live starts, dry runs and placement decisions."""

import re
from graphlib import TopologicalSorter, CycleError

from . import systemd


DEFAULTS = {
    "lane": "default", "depends_on": {}, "after_completion_seconds": 0,
    "memory_mib": 0, "cpu_slots": 0, "max_load_per_cpu": None, "batch": None,
}


def bounded(value, low, high):
    return type(value) is int and low <= value <= high


def validate(job):
    deps = job["depends_on"]
    load = job["max_load_per_cpu"]
    if not (
        isinstance(job["lane"], str) and re.fullmatch(r"[a-zA-Z0-9._-]{1,64}", job["lane"])
        and isinstance(deps, dict) and all(bounded(age, 1, 31536000) for age in deps.values())
        and bounded(job["after_completion_seconds"], 0, 31536000)
        and bounded(job["memory_mib"], 0, 10**9)
        and bounded(job["cpu_slots"], 0, 65536)
        and (load is None or type(load) in (float, int) and 0 < load <= 100)
    ):
        raise ValueError("invalid lane, capacity or dependency policy")
    batch = job["batch"]
    if batch is not None and not (
        isinstance(batch, dict) and set(batch) == {"min", "max", "target_seconds"}
        and bounded(batch["max"], 1, 10**9) and bounded(batch["min"], 1, batch["max"])
        and bounded(batch["target_seconds"], 1, 86400)
    ):
        raise ValueError("invalid batch bounds")


def timer_target(timer, timers):
    trigger = timers.get(timer, {}).get("activates") or timer.removesuffix(".timer") + ".service"
    return trigger.removeprefix("jobmarshal-request@").removeprefix("jobharbour-request@")


def blocked_graph(jobs, timers=None):
    graph = {name: job["depends_on"] for name, job in jobs.items()}
    for name, dependencies in graph.items():
        if timers is None and dependencies.keys() - jobs.keys():
            raise ValueError(f"{name} requires an unknown or unmanaged dependency")
    # A timer can target a differently named service. Only a runtime sample
    # establishes reservation edges. Missing schedules already hold admission.
    if timers is not None:
        for name, job in jobs.items():
            protected = {timer_target(timer, timers) for timer in job["reserve_before"] if timer in timers}
            graph[name] = set(graph[name]) | ((protected & jobs.keys()) - {name})
    sorter = TopologicalSorter(graph)
    try:
        sorter.prepare()
    except CycleError:
        # Keep unrelated work available if a live timer points at a different
        # service than its name implies. get_ready still drains the acyclic part.
        blocked = set(graph)
        while sorter.is_active():
            ready = sorter.get_ready()
            blocked.difference_update(ready)
            sorter.done(*ready)
        return blocked
    return set()


def validate_graph(jobs):
    blocked = blocked_graph(jobs)
    if blocked:
        raise ValueError("cyclic dependencies or reservations affect " + ", ".join(sorted(blocked)))


def mib(value):
    if not str(value).isdigit() or int(value) >= 2**60:
        return 0
    return (int(value) + 1048575) // 1048576


def record_usage(row, service):
    peak = max(mib(service.get("MemoryPeak")), mib(service.get("MemoryCurrent")))
    if peak:
        row["peak_mib"] = max(peak, row.get("peak_mib", 0))


def learn(row, job):
    run = row["last_run"]
    peak = row.pop("peak_mib", 0)
    if peak:
        run["peak_mib"] = peak
        row["recent_peaks"] = [*row.get("recent_peaks", []), peak][-8:]
        row["peak_observed_at"] = row["finished_at"]
    batch = job["batch"]
    if batch:
        size = batch_size(row, job)
        run["batch_size"] = size
        seconds = run.get("duration_seconds")
        if row["state"] != "succeeded" or seconds is None or seconds > batch["target_seconds"]:
            size = max(batch["min"], size // 2)
        elif seconds * 4 <= batch["target_seconds"] * 3:
            size = min(batch["max"], size + max(1, size // 10))
        row["batch_size"] = size


def batch_size(row, job):
    batch = job["batch"]
    if not batch:
        raise ValueError("job has no batch policy")
    return min(batch["max"], max(batch["min"], row.get("batch_size", batch["min"])))


def estimate(job, row, now=None):
    # Reservation learning is opt-in. Applying it to existing jobs on an
    # already tight host without an operator budget can starve them forever.
    if not job["memory_mib"]:
        return 0
    seen = row.get("peak_observed_at") or row.get("last_run", {}).get("finished_at")
    # Never discard the history of a low-frequency job solely because it
    # runs weekly. Decay only after a full day of waiting for another start.
    if (now is not None and seen is not None and row.get("state") in {"queued", "retry_wait"}
            and now - max(seen, row["requested_at"]) >= 86400):
        return job["memory_mib"]
    return max(job["memory_mib"], (max(row.get("recent_peaks", []), default=0) * 5 + 3) // 4)


def constraints(name, job, config, state, units, resources, active, now):
    row = state.get(name, {})
    reasons = []
    if row.get("paused"):
        reasons.append("paused")
    if row.get("state") == "uncertain":
        reasons.append("unresolved dispatch")
    if row.get("retry_at", 0) > now:
        reasons.append("waiting for retry")
    if row.get("cooldown_until", 0) > now:
        reasons.append("failure cooldown")
    if not systemd.managed(units[name]):
        reasons.append("requires a loaded oneshot service with Restart=no and RemainAfterExit=no")
    for dep, age in job["depends_on"].items():
        prior = state.get(dep, {})
        stamp = prior.get("last_run", {}).get("completed_at")
        if (dep in active or prior.get("state") != "succeeded"
                or stamp is None or not 0 <= now - stamp <= age):
            reasons.append(f"needs recent success: {dep}")
    required = estimate(job, row, now)
    pending = 0
    slots = job["cpu_slots"]
    if len(active) >= config["max_parallel"]:
        reasons.append("another managed job is active" if config["max_parallel"] == 1 else "parallel limit")
    for other in sorted(active):
        peer = config["jobs"][other]
        if config["max_parallel"] > 1:
            if job["lane"] == peer["lane"]:
                reasons.append(f"lane occupied: {job['lane']}")
            if set(job["locks"]).intersection(peer["locks"]):
                reasons.append(f"shared lock reserved by {other}")
            if name in peer["block_units"] or other in job["block_units"]:
                reasons.append(f"conflicts with {other}")
        # MemAvailable already excludes current usage. Reserve only the rest.
        # A stale estimate can permit a probe at the floor. Once selected,
        # reserve its full historic demand against subsequent candidates.
        peak = estimate(peer, state.get(other, {}))
        pending += max(0, peak - mib(units[other].get("MemoryCurrent")))
        slots += peer["cpu_slots"]
    available = resources.get("available_mib")
    budget = pending + required + config["reserve_mib"]
    if budget and (available is None or available < budget):
        reasons.append("predicted memory demand")
    if pending and available is not None and available - pending < job["min_available_mib"]:
        reasons.append("available memory after reservations")
    cpus = resources.get("cpu_count") or 0
    if slots > cpus:
        reasons.append("CPU slot limit")
    load = job["max_load_per_cpu"]
    if load is not None and (not cpus or resources.get("load1") is None or resources["load1"] > load * cpus):
        reasons.append("CPU load")
    return reasons
