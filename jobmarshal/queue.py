"""A durable queue for a small, fixed catalogue of systemd oneshots."""

import fcntl
import json
import os
import re
import secrets
import subprocess
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from . import capacity, evidence, logbook, outcomes, planning, systemd


UNIT = re.compile(r"[a-zA-Z0-9_.@:-]+\.(?:service|scope|timer)")
RUNNING = {"starting", "running"}
TERMINAL = {"succeeded", "failed", "deferred"}
PROTECTION = {"block_units": [], "locks": [], "min_free_mib": {},
              "min_available_mib": 0, "max_memory_full_avg60": None, "reserve_before": {}}
JOB_DEFAULTS = {**PROTECTION, **planning.DEFAULTS, **outcomes.DEFAULTS, "priority": 50, "retry_exit_codes": [],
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
        settings.keys() - {"jobs", "watch_units", "watch_locks", "age_seconds",
                           "max_parallel", "reserve_mib", "shadow_jobs", "shadow_prefix", "adaptive_parallel"}
        or not integer(settings.get("max_parallel", 1), 1, 64)
        or not integer(settings.get("reserve_mib", 0), 0, 10**9)
        or not isinstance(settings.get("shadow_jobs", {}), dict)
        or not isinstance(settings.get("shadow_prefix", ""), str)
        or not unit_list(settings.get("watch_units", []))
        or not isinstance(settings.get("watch_locks", []), list)
        or not all(absolute_path(p) for p in settings.get("watch_locks", []))
        or not integer(settings.get("age_seconds", 60), 1, 86400)
        or not isinstance(settings.get("jobs", {}), dict)
    ):
        raise ValueError("invalid policy settings")
    capacity.validate(settings.get("adaptive_parallel"), settings.get("max_parallel", 1))
    jobs = {}
    shadows = {}
    if settings.get("shadow_jobs", {}).keys() & settings.get("jobs", {}).keys():
        raise ValueError("a service cannot be both managed and in shadow mode")
    for unit, values in {**settings.get("jobs", {}), **settings.get("shadow_jobs", {})}.items():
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
        outcomes.validate(job)
        planning.validate(job)
        if unit in settings.get("jobs", {}):
            jobs[unit] = job
        else:
            shadows[unit] = job
    planning.validate_graph(jobs)
    planning.validate_graph({**jobs, **shadows})
    return {
        "jobs": jobs, "shadow_jobs": shadows, "shadow_prefix": settings.get("shadow_prefix", ""),
        "max_parallel": settings.get("max_parallel", 1), "reserve_mib": settings.get("reserve_mib", 0),
        "adaptive_parallel": settings.get("adaptive_parallel"),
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


@contextmanager
def updating(directory, now):
    with locked(directory) as (path, state):
        # Time spent waiting for the lock belongs to the previous transaction.
        now = int(time.time()) if now is None else now
        for unit, row in state.items():
            logbook.archive(directory, unit, row, now)
        yield path, state, now


def decisions(directory, unit, after=0, through=None, limit=200):
    with locked(directory) as (_, state):
        if unit not in state:
            raise ValueError("unknown service")
        return logbook.page(directory, unit, state[unit], after, through, limit)


def record(unit, row, now, *, coalesced=False):
    if row["state"] == "uncertain" and "resolution_id" not in row:
        row["resolution_id"] = secrets.token_hex(16)
    events = row.setdefault("events", [])
    event = {
        "unit": unit,
        "requested_at": row.get("requested_at"),
        "state": row["state"],
        "paused": row.get("paused", False),
        "reason": row.get("reason"),
        "attempt": row.get("attempts", 0),
        "retry_at": row.get("retry_at"),
        "exit_status": row.get("exit_status"),
        "result": row.get("result"),
    }
    if "queue_deadline_at" in row:
        event["queue_deadline_at"] = row["queue_deadline_at"]
    if row["state"] in TERMINAL | {"uncertain"} and row.get("last_run", {}).get("finished_at") == row.get("finished_at"):
        event["verification"] = row["last_run"].get("verification")
        event["classification"] = row["last_run"].get("classification")
        for field in ("committed", "work_status", "completed_at", "unit_completed_at"):
            if field in row["last_run"]:
                event[field] = row["last_run"][field]
    # A merged submission is evidence of a trigger, not a new job state.
    # Preserve the owning request and attempt for existing history readers.
    if coalesced:
        event["coalesced"] = True
        event["classification"] = "coalesced"
    elif events and all(events[-1].get(key) == value for key, value in event.items()):
        return
    # Enrich new events only. An upgrade must not re-emit an old completion.
    if row.get("attempts") == 1 and "started_at" in row:
        event["first_start"] = row["started_at"]
    sequence = events[-1]["sequence"] + 1 if events else 1
    events.append({**event, "at": now, "sequence": sequence})
    del events[:-32]


def feedback(directory, limit=50):
    with locked(directory) as (_, state):
        events = [event for row in state.values() for event in row.get("events", [])]
        return sorted(events, key=lambda event: (event["at"], event["unit"], event["sequence"]))[-limit:]


def count(row, key, amount=1):
    """Bound storage by UTC request date, independent of transition-feed truncation."""
    day = datetime.fromtimestamp(row["requested_at"], timezone.utc).date().isoformat()
    days = row.setdefault("daily", {})
    bucket = days.setdefault(day, {})
    bucket[key] = bucket.get(key, 0) + amount
    if len(days) > 31:
        del days[min(days)]


def new_request(row, now):
    kept = ("log_id", "log_cleanup", "logged_through", "log_error", "paused", "last_run", "events",
            "successful_durations", "consecutive_failures", "last_verified_at",
            "cooldown_until", "recent_peaks", "peak_observed_at", "batch_size", "totals", "daily", "recent_runs")
    request = {"state": "queued", "requested_at": now, "attempts": 0, "coalesced": 0,
               **{key: row[key] for key in kept if key in row}}
    count(request, "requests")
    return request


def request(directory, jobs, unit, now, resolve=False, expected_resolution=None):
    if unit not in jobs:
        raise ValueError(f"service is not managed: {unit}")
    with updating(directory, now) as (path, state, now):
        row = state.get(unit)
        if resolve and (not row or row["state"] != "uncertain"):
            raise ValueError(f"service has no uncertain dispatch: {unit}")
        if expected_resolution is not None and (
                not resolve or not expected_resolution or row.get("resolution_id") != expected_resolution):
            raise ValueError("the uncertain attempt changed; inspect its current receipt")
        superseded = (bool(row) and row["state"] == "uncertain" and not resolve
                      and jobs[unit]["supersede_uncertain"])
        if row and row["state"] not in TERMINAL | {"idle"} and not resolve and not superseded:
            count(row, "coalesced")
            if "coalesced" in row:  # Older pending requests have no per-request baseline.
                row["coalesced"] += 1
            if row["state"] in RUNNING:
                row["repeat_requested_at"] = now
            record(unit, row, now, coalesced=True)
            save(path, state)
            return row
        state[unit] = new_request(row or {}, now)
        if superseded:
            count(state[unit], "superseded_uncertain")
        record(unit, state[unit], now)
        save(path, state)
        return state[unit]


def set_paused(directory, jobs, unit, paused, now=None):
    if unit not in jobs:
        raise ValueError(f"service is not managed: {unit}")
    with updating(directory, now) as (path, state, now):
        row = state.setdefault(unit, {"state": "idle"})
        if paused:
            row["paused"] = True
        else:
            row.pop("paused", None)
        record(unit, row, now)
        save(path, state)
        return row


def sample(config, backend, observe=True):
    jobs = config["jobs"]
    names = set(jobs)
    names.update(unit for job in jobs.values() for unit in job["block_units"])
    resources = list(jobs.values())
    if observe:
        names.update(config["watch_units"])
        names.update(config["shadow_jobs"])
        names.update(unit for job in config["shadow_jobs"].values() for unit in job["block_units"])
        resources.extend(config["shadow_jobs"].values())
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


def reconcile(row, unit, job, boot_id, now, monotonic_us):
    if row["boot"] != boot_id:
        count(row, "uncertain")
        row.update(state="uncertain", reason="host rebooted after dispatch", finished_at=now)
        return
    planning.record_usage(row, unit)
    if systemd.busy(unit):
        row.update(state="running", reason="systemd job active")
        return
    stamp = int(unit.get("ExecMainStartTimestampMonotonic", "0") or "0")
    result = unit.get("Result")
    if stamp <= row["baseline"]:
        # A failed dependency or refused start may leave no execution timestamp.
        if now >= row["started_at"] + 60:
            count(row, "uncertain")
            row.update(state="uncertain", reason="systemd start receipt missing", finished_at=now)
        return
    code = int(unit.get("ExecMainStatus", "0") or "0")
    finished = int(unit.get("ExecMainExitTimestampMonotonic", "0") or "0")

    # Project each monotonic timestamp onto the same whole-second clock.
    # An attempt cannot start or finish before we asked systemd to launch it.
    def wall_time(value):
        return max(row["started_at"], now - (monotonic_us - value + 999_999) // 1_000_000)

    timing = {"started_at": None, "completed_at": None, "duration_seconds": None}
    if stamp <= monotonic_us:
        row["start_monotonic_us"] = stamp
        timing["started_at"] = wall_time(stamp)
    if stamp <= finished <= monotonic_us:
        # Dependencies age from the producer's exit. A long ExecStartPost
        # must not make its output fresh again when the service settles.
        row["exit_monotonic_us"] = finished
        duration = (finished - stamp) // 1_000_000
        timing.update(completed_at=wall_time(finished), main_duration_seconds=duration, duration_seconds=duration)
        # Ignore absent or stale transition timestamps on older managers.
        inactive = systemd.transition_us(unit, "InactiveEnterTimestampMonotonic")
        if finished <= inactive <= monotonic_us:
            entered = systemd.transition_us(unit, "InactiveExitTimestampMonotonic")
            start = entered if row["baseline"] < entered <= stamp else stamp
            row["exit_monotonic_us"] = inactive
            timing.update(unit_completed_at=wall_time(inactive), duration_seconds=(inactive - start) // 1_000_000)
    row.update(result=result, exit_status=code, finished_at=now, last_run={
        **timing,
        "result": result,
        "exit_status": code,
        "finished_at": now,
        "wait_seconds": max(0, row["started_at"] - row["requested_at"]),
        "attempt": row["attempts"],
    })
    outcomes.complete(row, job, unit, now)
    planning.learn(row, job)
    totals = row.setdefault("totals", {})
    keys = [row["state"]]
    if row["state"] == "succeeded" and row["attempts"] == 1:
        keys.append("first_attempt_successes")
    verification = row["last_run"].get("verification")
    if verification in {"verified", "exit_only", "unverified"}:
        keys.append(verification)
    increments = dict.fromkeys(keys, 1)
    if verification == "verified":
        run = row["last_run"]
        if run["completed_at"] is not None:
            # Until reconciliation, consumers of the queue still see the previous proof.
            previous_age = planning.output_age(row, now) if row.get("last_verified_at") else None
            if job["freshness_seconds"] and previous_age is not None:
                run["freshness_late_seconds"] = max(0, previous_age - job["freshness_seconds"])
            row["last_verified_at"] = run["completed_at"]
        if "work_status" in run:
            increments[run["work_status"]] = 1
            increments["committed"] = run["committed"]
    for key, amount in increments.items():
        totals[key] = totals.get(key, 0) + amount
        count(row, key, amount)


def decision(name, job, config, state, units, resources, active, timers, now):
    row = state.get(name, {})
    if name in active or systemd.busy(units[name]):
        return {"decision": "busy", "reasons": [], "predicted_mib": planning.estimate(job, row, now),
                "recent_max_seconds": max(row.get("successful_durations", []), default=None)}
    reasons = hold(job, resources, units)
    if config.get("draining"):
        reasons.append("waiting for removed service to settle")
    if name in config.get("cycle_holds", ()):
        reasons.append("cyclic dependency or protected timer")
    reasons.extend(reservations(job, timers, now, row.get("successful_durations", [])))
    for timer in job["reserve_before"]:
        protected = planning.timer_target(timer, timers)
        if protected != name and protected in config["jobs"] and (
            protected in active or state.get(protected, {}).get("state") in {"queued", "retry_wait"}
        ):
            reasons.append(f"protected request: {protected}")
    reasons.extend(planning.constraints(name, job, config, state, units, resources, active, now))
    return {"decision": "hold" if reasons else "eligible",
            "reasons": list(dict.fromkeys(reasons)), "predicted_mib": planning.estimate(job, row, now),
            "recent_max_seconds": max(row.get("successful_durations", []), default=None)}


def occupied(jobs, units, state):
    return {name for name in jobs if systemd.busy(units[name]) or state.get(name, {}).get("state") in RUNNING}


def admission_order(config, state, units, resources, timers, now, *, simultaneous=False):
    """Plan a single dispatch pass, reserving each proposed start before the next."""
    jobs = config["jobs"]
    active = occupied(jobs, units, state)
    if timers and "cycle_holds" not in config:
        config = {**config, "cycle_holds": planning.blocked_graph(jobs, timers)}
    if simultaneous:
        # A protected request arriving now must count before priority sorting,
        # even if a lower priority job has accumulated hours of ageing.
        state = dict(state)
        for name in jobs.keys() - active:
            row = state.get(name, {})
            if row.get("state", "idle") in TERMINAL | {"idle"}:
                state[name] = {**row, "state": "queued", "requested_at": now}
                state[name].pop("queue_deadline_at", None)
    eligible = []
    for name, job in jobs.items():
        row = state.get(name, {})
        queued = row.get("state") in {"queued", "retry_wait"}
        if not queued and not simultaneous:
            continue
        waited = max(0, now - row["requested_at"]) if queued else 0
        forecast = planning.freshness_forecast(job, row, now)
        boost = forecast["priority_boost"] if forecast else 0
        priority = job["priority"] + boost + waited // config["age_seconds"]
        eligible.append((-priority, now - waited, name, forecast))
    for rank, _, name, forecast in sorted(eligible):
        proposed = decision(name, jobs[name], config, state, units, resources, active, timers, now)
        if forecast:
            proposed.update(freshness=forecast, effective_priority=-rank)
        if proposed["decision"] == "eligible":
            active.add(name)
        yield name, proposed


def check_removed(state, jobs, backend, boot_id, now):
    """Keep unknown in-flight policy conflicts isolated until the old launch settles."""
    removed = {name for name, row in state.items() if name not in jobs and row["state"] in RUNNING}
    if not removed:
        return False
    units = backend.units(removed)
    pending = False
    for name in removed:
        row = state[name]
        if systemd.busy(units[name]) or (row["boot"] == boot_id and now < row["started_at"] + 60):
            pending = True
            row["reason"] = "policy removed during dispatch, waiting for service to settle"
        else:
            count(row, "uncertain")
            row.update(state="uncertain", reason="policy removed during dispatch, inspect output", finished_at=now)
    return pending


def recurrence_due(row, job, boot_id, monotonic_us, now):
    """One due request at most. Only idle and terminal jobs may enter a new cycle."""
    settled = TERMINAL | ({"uncertain"} if job["supersede_uncertain"] else set())
    if row.get("state", "idle") not in settled | {"idle"}:
        return False
    if row.get("boot") != boot_id:
        if job["boot_delay_seconds"] is not None:
            return monotonic_us >= job["boot_delay_seconds"] * 1_000_000
        if job["first_delay_seconds"] is not None:
            if row.get("first_boot") != boot_id:
                row.update(first_boot=boot_id, first_seen_us=monotonic_us)
            return monotonic_us - row["first_seen_us"] >= job["first_delay_seconds"] * 1_000_000
    if row.get("state") not in settled:
        return False
    if job["after_completion_seconds"]:
        if job["use_exit_clock"] and row.get("boot") == boot_id and row.get("exit_monotonic_us"):
            return monotonic_us - row["exit_monotonic_us"] >= job["after_completion_seconds"] * 1_000_000
        return now >= row["finished_at"] + job["after_completion_seconds"]
    interval = job["after_start_seconds"]
    if not interval:
        return False
    if row.get("boot") == boot_id and "start_monotonic_us" in row:
        return monotonic_us - row["start_monotonic_us"] >= interval * 1_000_000
    # Across boots or an older queue format, err on the side of waiting.
    return now >= row["finished_at"] + interval


def tick(directory, config, now, backend=systemd):
    from . import trials
    installed = config
    with updating(directory, now) as (path, state, now):
        config = trials.overlay(directory, installed)
        units, resources = sample(config, backend, observe=False)
        config["max_parallel"] = capacity.current(directory, installed, resources, now)
        jobs = config["jobs"]
        boot_id = backend.boot()
        monotonic_us = backend.monotonic_us()
        for name, job in jobs.items():
            if job["first_delay_seconds"] is not None:
                state.setdefault(name, {"state": "idle"})
            row = state.get(name, {})
            if recurrence_due(row, job, boot_id, monotonic_us, now):
                state[name] = new_request(row, now)
                if row.get("state") == "uncertain":
                    count(state[name], "superseded_uncertain")
                record(name, state[name], now)
            if planning.overdue(job, row, now) and "queue_deadline_at" not in row:
                row["queue_deadline_at"] = row["requested_at"] + job["max_queue_seconds"]
                count(row, "queue_deadline_misses")
        timers = {}
        if any(job["reserve_before"] and state.get(unit, {}).get("state") in {"queued", "retry_wait"}
               for unit, job in jobs.items()):
            try:
                timers = backend.timers()
            except (subprocess.SubprocessError, OSError, ValueError):
                # Apply the reservation hold only to jobs that depend on the missing sample.
                pass
        if check_removed(state, jobs, backend, boot_id, now):
            config = {**config, "draining": True}
        for unit, row in state.items():
            if unit in jobs and row["state"] in RUNNING | {"queued", "retry_wait"}:
                evidence.track_policy(row, config["identities"][unit])
        repeats = []
        for unit, row in state.items():
            if row["state"] not in RUNNING or unit not in jobs:
                continue
            reconcile(row, units[unit], jobs[unit], boot_id, now, monotonic_us)
            if evidence.interrupted(row) and jobs[unit]["supersede_uncertain"] and "repeat_requested_at" in row:
                repeats.append(unit)
        for row in state.values():
            # Covers every way an attempt can end, including a reboot or a removed policy.
            if row.get("finished_at") == now and row.get("remembered") != row.get("requested_at"):
                evidence.remember(row)
                if row["state"] != "retry_wait":
                    row["remembered"] = row["requested_at"]
        for unit in repeats:
            # A later request joined an attempt that left no record. Without this a daily job would lose a day.
            # It starts waiting now: its original time could already be past the queue deadline.
            record(unit, state[unit], now)
            state[unit] = new_request(state[unit], now)
            evidence.track_policy(state[unit], config["identities"][unit])
            count(state[unit], "superseded_uncertain")
            record(unit, state[unit], now)
        dispatched = []
        limited = False
        for selected, proposed in admission_order(config, state, units, resources, timers, now):
            job = jobs[selected]
            evidence.measure_wait(state[selected], proposed["reasons"], now)
            if proposed["decision"] != "eligible":
                reason = "; ".join(proposed["reasons"]) or "service active"
                evidence.note_hold(state[selected], proposed["reasons"])
                evidence.sample_hold(state[selected], now, boot_id, resources,
                                     (name for name, unit in units.items() if systemd.busy(unit)))
                limited |= capacity.only_blocker(proposed["reasons"])
                if dispatched and reason == "another managed job is active":
                    reason = f"queued behind {dispatched[0]}"
                # Preserve the actual failure while a retry is sleeping.
                if state[selected].get("retry_at", 0) <= now:
                    state[selected]["reason"] = reason
                continue
            dispatched.append(selected)
            row = state[selected]
            row.update(state="starting", reason="dispatching to systemd", started_at=now, boot=boot_id,
                       baseline=int(units[selected].get("ExecMainStartTimestampMonotonic", "0") or "0"),
                       attempts=row["attempts"] + 1)
            for field in ("exit_monotonic_us", "start_monotonic_us", "retry_at", "finished_at", "result", "exit_status"):
                row.pop(field, None)
            count(row, "attempts")
            if row["attempts"] == 1:
                row["first_wait_seconds"] = max(0, now - row["requested_at"])
                count(row, "first_wait_seconds", row["first_wait_seconds"])
            outcomes.prepare(row, job, now)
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
        tune(directory, installed, state, resources, now, limited)
        return state


def tune(directory, config, state, resources, now, limited):
    """Runs under the queue lock once dispatch is durable. Its failure leaves the last safe settings."""
    from . import trials
    for step in (lambda: trials.settle(directory, config, state, now),
                 lambda: adapt(directory, config, state, now, resources, limited)):
        try:
            step()
        except (OSError, ValueError, KeyError, TypeError, AttributeError, ArithmeticError, RecursionError):
            continue


def adapt(directory, config, state, now, resources, limited):
    if config["adaptive_parallel"] is None:
        return
    saved = capacity.read(directory)
    killed = any(run.get("finished_at") == now and evidence.memory_kill(run)
                 for run in (row.get("last_run", {}) for row in state.values()))
    updated = capacity.adjust(config, saved, resources.get("memory_full_avg60"), now,
                              limited=limited, memory_failure=killed, resources=resources)
    if updated != saved:
        save(directory / f"{capacity.FILE}.json", updated)


def report(directory, config, now, backend=systemd):
    with locked(directory) as (_, state):
        units, resources = sample(config, backend)
        return {"checked_at": now, "jobs": state, "units": units, "resources": resources}
