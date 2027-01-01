"""One admission model for live starts, dry runs and placement decisions."""

import re
from graphlib import TopologicalSorter, CycleError
from pathlib import Path

from . import capacity, outcomes, systemd


DEFAULTS = {
    "freshness_seconds": 0, "freshness_boost": 0,
    "max_io_full_avg60": None, "max_cpu_some_avg60": None, "min_swap_free_mib": 0,
    "lane": "default", "depends_on": {}, "after_completion_seconds": 0,
    "use_exit_clock": False, "after_start_seconds": 0, "boot_delay_seconds": None, "first_delay_seconds": None,
    "max_queue_seconds": 0, "late_policy": "run", "upstream_receipt": None,
    "memory_mib": 0, "cpu_slots": 0, "max_load_per_cpu": None, "batch": None, "guaranteed": False,
}


def bounded(value, low, high):
    return type(value) is int and low <= value <= high


def validate(job):
    deps = job["depends_on"]
    load = job["max_load_per_cpu"]
    if type(job["guaranteed"]) is not bool:
        raise ValueError("guaranteed must be a boolean")
    if not (
        isinstance(job["lane"], str) and re.fullmatch(r"[a-zA-Z0-9._-]{1,64}", job["lane"])
        and isinstance(deps, dict) and all(bounded(age, 1, 31536000) for age in deps.values())
        and bounded(job["after_completion_seconds"], 0, 31536000)
        and bounded(job["freshness_seconds"], 0, 31536000)
        and bounded(job["min_swap_free_mib"], 0, 10**9)
        and all(job["max_" + key] is None or capacity.percentage(job["max_" + key])
                for key in capacity.PRESSURES)
        and bounded(job["memory_mib"], 0, 10**9)
        and bounded(job["cpu_slots"], 0, 65536)
        and (load is None or type(load) in (float, int) and 0 < load <= 100)
    ):
        raise ValueError("invalid lane, capacity or dependency policy")
    if (not bounded(job["freshness_boost"], 0, 100)
            or (job["freshness_boost"] and not (job["freshness_seconds"] and job["receipt"]))):
        raise ValueError("freshness_boost requires 0..100 points and a receipt with a freshness target")
    delays = [job[k] for k in ("boot_delay_seconds", "first_delay_seconds") if job[k] is not None]
    if (type(job["use_exit_clock"]) is not bool or (job["use_exit_clock"] and not job["after_completion_seconds"])
            or not bounded(job["after_start_seconds"], 0, 31536000)
            or (job["after_completion_seconds"] and job["after_start_seconds"])
            or len(delays) > 1 or any(not bounded(n, 0, 31536000) for n in delays)
            or (delays and not (job["after_completion_seconds"] or job["after_start_seconds"]))):
        raise ValueError("invalid recurrence or initial delay")
    if (not bounded(job["max_queue_seconds"], 0, 31536000)
            or job["late_policy"] not in ("run", "hold")
            or (job["late_policy"] == "hold" and not job["max_queue_seconds"])):
        raise ValueError("invalid queue deadline")
    if job["upstream_receipt"] is not None:
        validate_upstream(job["upstream_receipt"])
    batch = job["batch"]
    if batch is not None and not (
        isinstance(batch, dict) and set(batch) == {"min", "max", "target_seconds"}
        and bounded(batch["max"], 1, 10**9) and bounded(batch["min"], 1, batch["max"])
        and bounded(batch["target_seconds"], 1, 86400)
    ):
        raise ValueError("invalid batch bounds")


def validate_upstream(spec):
    keys = {"path", "producer", "result_id", "max_age_seconds", "max_lag_seconds"}
    if not isinstance(spec, dict) or set(spec) != keys:
        raise ValueError("invalid upstream receipt settings")
    path = spec["path"]
    if (not isinstance(path, str) or not path.startswith("/") or str(Path(path)) != path
            or path.startswith("//") or not Path(path).name or ".." in Path(path).parts
            or any(c in path for c in "*?[\0")
            or any(not isinstance(spec[key], str) or not re.fullmatch(r"[a-zA-Z0-9._@:-]{1,160}", spec[key])
                   for key in ("producer", "result_id"))
            or not bounded(spec["max_age_seconds"], 1, 31536000)
            or not bounded(spec["max_lag_seconds"], 0, 31536000)):
        raise ValueError("invalid upstream receipt policy")


def upstream_hold(spec, now):
    """Read the trusted local mirror. Copy time cannot refresh a stale producer result."""
    try:
        parent = Path(spec["path"]).parent
        if parent.resolve(strict=True) != parent:
            return "upstream receipt unavailable"
        path, stamp = outcomes.latest(spec)
        if stamp is None:
            return "upstream receipt unavailable"
        record = outcomes.read_object(path, stamp)
    except (OSError, ValueError, RuntimeError):
        return "upstream receipt unavailable"
    fields = {"schema", "status", "producer", "result_id", "completed_at", "observed_at", "lag_seconds"}
    if (record.keys() != fields or record["schema"] != "jobmarshal/upstream-v1" or record["status"] != "verified"
            or record.get("producer") != spec["producer"] or record.get("result_id") != spec["result_id"]):
        return "upstream result not verified"
    completed = record.get("completed_at")
    observed = record.get("observed_at")
    lag = record.get("lag_seconds")
    if (not bounded(completed, 0, now) or not bounded(observed, completed, now)
            or not bounded(lag, 0, 2**63 - 1)):
        return "invalid upstream observation"
    if now - completed > spec["max_age_seconds"]:
        return "stale upstream result"
    if lag + (now - observed) > spec["max_lag_seconds"]:
        return "upstream lag exceeds limit"
    return None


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
        row["request_peak_mib"] = max(peak, row.get("request_peak_mib", 0))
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


def pending_memory(job, row, unit):
    """MemAvailable already excludes current usage. Reserve only the rest."""
    return max(0, estimate(job, row) - mib(unit.get("MemoryCurrent")))


def output_age(row, now):
    proof = row.get("last_verified_at")
    run = row.get("last_run", {})
    if proof is None and run.get("verification") == "verified":
        proof = run.get("completed_at")
    return now - proof if type(proof) is int and 0 < proof <= now else None


def freshness_forecast(job, row, now):
    """Estimate slack at the earliest possible start. Never predict when a lock will clear."""
    limit = job.get("freshness_seconds")
    if not limit or row.get("state") not in {"queued", "retry_wait"} or row.get("paused"):
        return None
    age = output_age(row, now)
    if age is None:
        return None
    durations = [r["duration_seconds"] for r in row.get("recent_runs", [])[-8:]
                 if r.get("state") == "succeeded" and r.get("verification") == "verified"
                 and bounded(r.get("duration_seconds"), 0, 31536000)]
    if len(durations) < 3:
        return None
    budget = (max(durations) * 5 + 3) // 4
    backoff = max(0, row.get("retry_at", now) - now)
    slack = limit - age - budget - backoff
    boost = min(job.get("freshness_boost", 0), 100 - job.get("priority", 50)) if slack <= 0 else 0
    return {"samples": len(durations), "runtime_budget_seconds": budget, "backoff_seconds": backoff,
            "deadline_at": now + limit - age, "slack_seconds": slack, "priority_boost": boost}


def overdue(job, row, now):
    """Measure admission delay once per request, independently of retry delays."""
    return (job["max_queue_seconds"] > 0 and row.get("state") == "queued"
            and ("queue_deadline_at" in row or now - row["requested_at"] > job["max_queue_seconds"]))


def constraints(name, job, config, state, units, resources, active, now):
    row = state.get(name, {})
    reasons = []
    if job["late_policy"] == "hold" and overdue(job, row, now):
        reasons.append("queue deadline exceeded")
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
    if job["upstream_receipt"] is not None:
        if reason := upstream_hold(job["upstream_receipt"], now):
            reasons.append(reason)
    for dep, age in job["depends_on"].items():
        prior = state.get(dep, {})
        stamp = prior.get("last_run", {}).get("completed_at")
        if (dep in active or prior.get("state") != "succeeded"
                or stamp is None or not 0 <= now - stamp <= age):
            reasons.append(f"needs recent success: {dep}")
    required = estimate(job, row, now)
    pending = 0
    slots = job["cpu_slots"]
    # A guaranteed job never waits for shared capacity. Its own thresholds, lane, locks and conflicts still apply,
    # and other jobs still count what it uses.
    shared = not job["guaranteed"]
    if shared and len(active) >= config["max_parallel"]:
        reasons.append("another managed job is active" if config["max_parallel"] == 1 else "parallel limit")
    for other in sorted(active):
        peer = config["jobs"][other]
        # An adaptive limit of one can grow, so report the real conflict rather than the limit. A guaranteed job is not
        # stopped by the limit, so only these rules keep it apart.
        if config["max_parallel"] > 1 or config.get("adaptive_parallel") or not shared:
            if job["lane"] == peer["lane"]:
                reasons.append(f"lane occupied: {job['lane']}")
            if set(job["locks"]).intersection(peer["locks"]):
                reasons.append(f"shared lock reserved by {other}")
            if name in peer["block_units"] or other in job["block_units"]:
                reasons.append(f"conflicts with {other}")
        # A stale estimate can permit a probe at the floor. Once selected,
        # reserve its full historic demand against subsequent candidates.
        pending += pending_memory(peer, state.get(other, {}), units[other])
        slots += peer["cpu_slots"]
    available = resources.get("available_mib")
    budget = pending + required + config["reserve_mib"]
    if shared and budget and (available is None or available < budget):
        reasons.append("predicted memory demand")
    if pending and available is not None and available - pending < job["min_available_mib"]:
        reasons.append("available memory after reservations")
    cpus = resources.get("cpu_count") or 0
    if shared and slots > cpus:
        reasons.append("CPU slot limit")
    load = job["max_load_per_cpu"]
    measured = resources.get("load1")
    if load is not None and (not cpus or type(measured) not in (int, float) or not 0 <= measured <= load * cpus):
        reasons.append("CPU load")
    for key in ("io_full_avg60", "cpu_some_avg60"):
        maximum = job["max_" + key]
        value = resources.get(key)
        if maximum is not None and (not capacity.percentage(value) or value > maximum):
            reasons.append(capacity.PRESSURES[key])
    swap = job["min_swap_free_mib"]
    if swap and not bounded(resources.get("swap_free_mib"), swap, 10**12):
        reasons.append("swap headroom")
    return reasons
