"""A durable queue for a small, fixed catalogue of systemd oneshots."""

import fcntl
import json
import os
import re
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from . import systemd


UNIT = re.compile(r"[a-zA-Z0-9_.@:-]+\.(?:service|scope|timer)")
RUNNING = {"starting", "running"}
TERMINAL = {"succeeded", "failed"}
PROTECTION = {"block_units": [], "locks": [], "min_free_mib": {},
              "min_available_mib": 0, "max_memory_full_avg60": None, "reserve_before": {}}
JOB_DEFAULTS = {**PROTECTION, "priority": 50, "retry_exit_codes": [],
                "max_attempts": 1, "retry_delay_seconds": 300}


def number(value, lower, upper):
    return type(value) in (int, float) and lower <= value <= upper


def integer(value, lower, upper):
    return type(value) is int and lower <= value <= upper


def unit_list(values):
    return isinstance(values, list) and all(isinstance(x, str) and UNIT.fullmatch(x) for x in values)


def absolute_path(value):
    return isinstance(value, str) and Path(value).is_absolute()


def policy(settings):
    if (
        settings.keys() - {"jobs", "watch_units", "watch_locks", "age_seconds"}
        or not unit_list(settings.get("watch_units", []))
        or not isinstance(settings.get("watch_locks", []), list)
        or not all(absolute_path(p) for p in settings.get("watch_locks", []))
        or not integer(settings.get("age_seconds", 60), 1, 86400)
        or not isinstance(settings.get("jobs", {}), dict)
    ):
        raise ValueError("invalid policy settings")
    jobs = {}
    for unit, values in settings.get("jobs", {}).items():
        if not unit_list([unit]) or not unit.endswith(".service") or not isinstance(values, dict):
            raise ValueError(f"invalid managed service: {unit}")
        job = {**JOB_DEFAULTS, **values}
        if (
            values.keys() - JOB_DEFAULTS.keys()
            or not unit_list(job["block_units"])
            or unit in job["block_units"]
            or not isinstance(job["locks"], list)
            or not all(absolute_path(p) for p in job["locks"])
            or not isinstance(job["min_free_mib"], dict)
            or not all(absolute_path(p) and integer(n, 1, 10**12) for p, n in job["min_free_mib"].items())
            or not isinstance(job["reserve_before"], dict)
            or not all(unit_list([timer]) and timer.endswith(".timer") and integer(seconds, 1, 86400)
                       for timer, seconds in job["reserve_before"].items())
            or not integer(job["min_available_mib"], 0, 10**9)
            or not (job["max_memory_full_avg60"] is None or number(job["max_memory_full_avg60"], 0, 100))
            or not integer(job["priority"], 0, 100)
            or not integer(job["max_attempts"], 1, 10)
            or not integer(job["retry_delay_seconds"], 1, 86400)
            or not isinstance(job["retry_exit_codes"], list)
            or not all(integer(n, 1, 255) for n in job["retry_exit_codes"])
        ):
            raise ValueError(f"invalid job policy: {unit}")
        jobs[unit] = job
    return {
        "jobs": jobs,
        "watch_units": settings.get("watch_units", []),
        "watch_locks": settings.get("watch_locks", []),
        "age_seconds": settings.get("age_seconds", 60),
    }


def save(path, state):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        try:
            json.dump(state, file, sort_keys=True, allow_nan=False)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
            os.replace(temporary, path)
            descriptor = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        finally:
            temporary.unlink(missing_ok=True)


@contextmanager
def locked(directory, name="queue"):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / f"{name}.json"
    with (directory / f"{name}.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            state = json.loads(path.read_text())
        except FileNotFoundError:
            state = {}
        yield path, state


def record(unit, row, now):
    events = row.setdefault("events", [])
    event = {
        "unit": unit,
        "state": row["state"],
        "paused": row.get("paused", False),
        "reason": row.get("reason"),
        "attempt": row.get("attempts", 0),
        "retry_at": row.get("retry_at"),
        "exit_status": row.get("exit_status"),
        "result": row.get("result"),
    }
    if events and all(events[-1].get(key) == value for key, value in event.items()):
        return
    sequence = events[-1]["sequence"] + 1 if events else 1
    events.append({**event, "at": now, "sequence": sequence})
    del events[:-32]


def feedback(directory, limit=50):
    with locked(directory) as (_, state):
        events = [event for row in state.values() for event in row.get("events", [])]
        return sorted(events, key=lambda event: (event["at"], event["unit"], event["sequence"]))[-limit:]


def request(directory, jobs, unit, now, resolve=False):
    if unit not in jobs:
        raise ValueError(f"service is not managed: {unit}")
    with locked(directory) as (path, state):
        row = state.get(unit)
        if resolve and (not row or row["state"] != "uncertain"):
            raise ValueError(f"service has no uncertain dispatch: {unit}")
        if row and row["state"] not in TERMINAL | {"idle"} and not resolve:
            return row
        state[unit] = {"state": "queued", "requested_at": now, "attempts": 0}
        for field in ("paused", "last_run", "events", "successful_durations"):
            if row and field in row:
                state[unit][field] = row[field]
        record(unit, state[unit], now)
        save(path, state)
        return state[unit]


def set_paused(directory, jobs, unit, paused, now=None):
    if unit not in jobs:
        raise ValueError(f"service is not managed: {unit}")
    with locked(directory) as (path, state):
        row = state.setdefault(unit, {"state": "idle"})
        if paused:
            row["paused"] = True
        else:
            row.pop("paused", None)
        record(unit, row, int(time.time()) if now is None else now)
        save(path, state)
        return row


def sample(config, backend, observe=True):
    jobs = config["jobs"]
    names = set(jobs)
    names.update(unit for job in jobs.values() for unit in job["block_units"])
    resources = list(jobs.values())
    if observe:
        names.update(config["watch_units"])
        resources.append({"locks": config["watch_locks"], "min_free_mib": {}})
    return backend.units(names), backend.resources(resources)


def reservations(job, timers, now, successful_durations=()):
    reasons = []
    # Learn from the slowest recent good run with a 25% margin. The
    # configured window always bounds the estimate from below.
    learned = min(86400, (max(successful_durations, default=0) * 5 + 3) // 4)
    for name, minimum in job["reserve_before"].items():
        window = max(minimum, learned)
        next_trigger = timers.get(name, {}).get("next")
        # systemd uses real-time microseconds and may return no next trigger.
        # An unconfirmed protected schedule should not give lower-priority work a slot.
        if not integer(next_trigger, 1, 10**17):
            reasons.append(f"protected schedule unavailable: {name}")
        elif next_trigger <= (now + window) * 1_000_000:
            reasons.append(f"time reserved for {name} ({window}s)")
    return reasons


def hold(job, resources, units):
    reasons = []
    memory = resources["available_mib"]
    if job["min_available_mib"] and (memory is None or memory < job["min_available_mib"]):
        reasons.append("available memory")
    pressure = resources["memory_full_avg60"]
    maximum = job["max_memory_full_avg60"]
    if maximum is not None and (pressure is None or pressure > maximum):
        reasons.append("memory pressure")
    for path, minimum in job["min_free_mib"].items():
        free = resources["disks_mib"][path]
        if free is None or free < minimum:
            reasons.append(f"disk headroom: {path}")
    for path in job["locks"]:
        marker = resources["locks"][path]
        if marker is None or marker["held"]:
            reasons.append(f"lock: {path}")
    for unit in job["block_units"]:
        if units[unit]["LoadState"] != "loaded" or systemd.busy(units[unit]):
            reasons.append(f"protected unit: {unit}")
    return reasons


def reconcile(row, unit, job, boot_id, now):
    if row["boot"] != boot_id:
        row.update(state="uncertain", reason="host rebooted after dispatch", finished_at=now)
        return
    if systemd.busy(unit):
        row.update(state="running", reason="systemd job active")
        return
    stamp = int(unit.get("ExecMainStartTimestampMonotonic", "0") or "0")
    result = unit.get("Result")
    if stamp <= row["baseline"]:
        # A failed dependency or refused start may leave no execution timestamp.
        if now >= row["started_at"] + 60:
            row.update(state="uncertain", reason="systemd start receipt missing", finished_at=now)
        return
    code = int(unit.get("ExecMainStatus", "0") or "0")
    finished = int(unit.get("ExecMainExitTimestampMonotonic", "0") or "0")
    duration = (finished - stamp) // 1_000_000 if finished >= stamp else None
    row.update(result=result, exit_status=code, finished_at=now, last_run={
        "result": result,
        "exit_status": code,
        "finished_at": now,
        "duration_seconds": duration,
        "wait_seconds": max(0, row["started_at"] - row["requested_at"]),
        "attempt": row["attempts"],
    })
    if result == "success" and unit.get("ExecMainCode") == "1" and code == 0:
        if duration is not None:
            row["successful_durations"] = [*row.get("successful_durations", []), duration][-8:]
        row.update(state="succeeded", reason="systemd exited successfully")
    elif (
        result == "exit-code" and unit.get("ExecMainCode") == "1"
        and code in job["retry_exit_codes"] and row["attempts"] < job["max_attempts"]
    ):
        delay = job["retry_delay_seconds"] * 2 ** (row["attempts"] - 1)
        row.update(state="retry_wait", reason=f"retryable exit {code}", retry_at=now + delay)
    else:
        row.update(state="failed", reason=f"systemd result: {result or 'unknown'}")


def tick(directory, config, now, backend=systemd):
    with locked(directory) as (path, state):
        units, resources = sample(config, backend, observe=False)
        jobs = config["jobs"]
        timers = {}
        if any(job["reserve_before"] and state.get(unit, {}).get("state") in {"queued", "retry_wait"}
               for unit, job in jobs.items()):
            try:
                timers = backend.timers()
            except (subprocess.SubprocessError, OSError, ValueError):
                # Apply the reservation hold only to jobs that depend on the missing sample.
                pass
        boot_id = backend.boot()
        for unit, row in state.items():
            if row["state"] not in RUNNING:
                continue
            if unit not in jobs:
                raise ValueError(f"in-flight unit removed from policy: {unit}")
            reconcile(row, units[unit], jobs[unit], boot_id, now)
        active = any(systemd.busy(units[unit]) for unit in jobs)
        active |= any(row["state"] in RUNNING for row in state.values())
        eligible = []
        for unit, job in jobs.items():
            row = state.get(unit)
            if not row or row["state"] not in {"queued", "retry_wait"}:
                continue
            if row.get("paused"):
                continue
            if row.get("retry_at", 0) > now:
                continue
            reasons = hold(job, resources, units) + reservations(job, timers, now, row.get("successful_durations", []))
            if not systemd.managed(units[unit]):
                reasons.append("requires a loaded oneshot service with Restart=no and RemainAfterExit=no")
            if active:
                reasons.append("another managed job is active")
            row["reason"] = "; ".join(reasons) or "eligible"
            if not reasons:
                priority = job["priority"] + (now - row["requested_at"]) // config["age_seconds"]
                eligible.append((-priority, row["requested_at"], unit))
        if eligible:
            selected = min(eligible)[2]
            for _, _, unit in eligible:
                if unit != selected:
                    state[unit]["reason"] = f"queued behind {selected}"
            row = state[selected]
            row.update(state="starting", reason="dispatching to systemd", started_at=now, boot=boot_id,
                       baseline=int(units[selected].get("ExecMainStartTimestampMonotonic", "0") or "0"),
                       attempts=row["attempts"] + 1)
            for field in ("retry_at", "finished_at", "result", "exit_status"):
                row.pop(field, None)
            # Save the intent first. If the launcher dies during its call, the
            # next tick reconciles from systemd before any further dispatch.
            for unit, pending in state.items():
                record(unit, pending, now)
            save(path, state)
            try:
                backend.start(selected)
            except (subprocess.SubprocessError, OSError):
                row.update(reason="systemd start was not acknowledged; waiting for receipt")
            else:
                row.update(reason="systemd accepted the start")
        for unit, row in state.items():
            record(unit, row, now)
        save(path, state)
        return state


def report(directory, config, now, backend=systemd):
    with locked(directory) as (_, state):
        units, resources = sample(config, backend)
        return {"checked_at": now, "jobs": state, "units": units, "resources": resources}
