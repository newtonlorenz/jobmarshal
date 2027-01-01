"""Discover systemd jobs and associate timer triggers with their work."""

import re
import socket
import time

from . import advise, capacity, planning, queue, systemd, telemetry, trials


TIMER_PROPERTIES = ("Id", "Description", "Unit", "ActiveState", "UnitFileState",
                    "TimersCalendar", "TimersMonotonic", "RandomizedDelayUSec")
SERVICE_PROPERTIES = (*systemd.PROPERTIES, "InvocationID", "Description", "Transient", "ExecMainStartTimestamp", "ExecMainExitTimestamp")
SCHEDULE = re.compile(r"{ (On\w+?)=(.*?) ; next_elapse=")
TIMER_REQUEST = "jobmarshal-request@"


def identifiers(output):
    return {line.split()[0] for line in output.splitlines() if line.strip()}


def describe(names, properties):
    result = {}
    names = sorted(names)
    for offset in range(0, len(names), 48):
        command = ("show", "--all", "--property=" + ",".join(properties), "--", *names[offset:offset + 48])
        for block in systemd.systemctl(*command).strip().split("\n\n"):
            values = {}
            for line in block.splitlines():
                key, sep, value = line.partition("=")
                if sep:
                    values.setdefault(key, []).append(value)
            if "Id" in values:
                result[values["Id"][0]] = values
    return result


def cadence(timer):
    expressions = []
    for key in ("TimersCalendar", "TimersMonotonic"):
        for spec in timer.get(key, []):
            for name, value in SCHEDULE.findall(spec):
                expressions.append({"kind": name.removesuffix("USec"), "value": value})
    return expressions


def description(row):
    # Transient units can default their description to the entire launch command.
    if row.get("Transient") == "yes":
        return "Transient systemd service"
    return (row.get("Description") or "")[:240] or None


def collect(directory, config, now=None, *, include_journal=True):
    now = int(time.time()) if now is None else now
    ceiling = config["max_parallel"]
    config = trials.overlay(directory, config)
    snapshot = queue.report(directory, config, now)
    config["max_parallel"] = capacity.current(directory, config, snapshot["resources"], now)
    schedule = systemd.timers()
    names = identifiers(systemd.systemctl("list-unit-files", "--type=timer", "--no-legend", "--plain"))
    # Templates alone have no schedule. The running instances are in list-timers.
    names = {name for name in names | schedule.keys() if queue.UNIT.fullmatch(name) and not name.endswith("@.timer")}
    timers = {}
    for unit, values in describe(names, TIMER_PROPERTIES).items():
        row = {key: entries[-1] for key, entries in values.items()}
        trigger = row.get("Unit") or schedule.get(unit, {}).get("activates") or ""
        if not trigger.endswith(".service"):
            continue
        service = trigger.removeprefix(TIMER_REQUEST).removeprefix("jobharbour-request@")
        if not queue.UNIT.fullmatch(service):
            continue
        timer = schedule.get(unit, {})
        timers.setdefault(service, []).append({
            "unit": unit, "target": trigger, "description": row.get("Description"),
            "active": row.get("ActiveState"), "enabled": row.get("UnitFileState"),
            "cadence": cadence(values), "jitter": row.get("RandomizedDelayUSec"),
            "last": timer.get("last"), "next": timer.get("next"),
        })
    active = identifiers(systemd.systemctl("list-units", "--type=service", "--state=running,activating,failed",
                                           "--no-legend", "--plain"))
    names = {name for name in active | timers.keys() | snapshot["units"].keys() | snapshot["jobs"].keys()
             if queue.UNIT.fullmatch(name) and name.endswith(".service")}
    reported = describe(names, SERVICE_PROPERTIES)
    jobs = []
    for unit in sorted(names):
        row = {key: values[-1] for key, values in reported.get(unit, {}).items()}
        state = snapshot["jobs"].get(unit, {})
        managed = unit in config["jobs"]
        service_timers = timers.get(unit, [])
        # Ignore the internal submission instances. Their real workload already owns the row.
        if unit.startswith((TIMER_REQUEST, "jobharbour-request@")) and not managed:
            continue
        failures = row.get("ActiveState") == "failed"
        running = row.get("ActiveState") in {"active", "activating", "reloading"} or state.get("state") in queue.RUNNING
        jobs.append({
            "unit": unit, "description": description(row), "managed": managed,
            "queue": state, "policy": config["jobs"].get(unit), "timers": service_timers,
            "state": "running" if running else "failed" if failures else "scheduled" if service_timers else "idle",
            "systemd": {key: value for key, value in row.items() if key != "Description"},
        })
    apply_predictions(config, jobs, snapshot, schedule, now)
    data = {"decision_log": 1, "host": socket.gethostname(), "checked_at": now, "resources": snapshot["resources"],
            "jobs": jobs, "max_parallel": config["max_parallel"], "max_parallel_ceiling": ceiling,
            "reserve_mib": config["reserve_mib"]}
    saved = trials.read(directory)
    data["trials"] = {"current": saved.get("current", {}), "recent": saved.get("history", [])[-10:]}
    calendar = {unit for unit, rows in timers.items()
                if any(c["kind"] == "OnCalendar" for t in rows for c in t["cadence"])}
    data["recommendations"] = advise.recommend(config, snapshot["jobs"], calendar_units=calendar, now=now,
                                               saved_capacity=capacity.read(directory),
                                               current_trials=saved.get("current"))
    if include_journal:
        data.update(telemetry.collect(jobs, now))
        data["clean_restarts"] = telemetry.clean_restarts(jobs, now)
        with queue.locked(directory, "shadow") as (_, summary):
            data["shadow_summary"] = summary
    return data


def single_handover(name, job, config, state, units, resources, schedule, now):
    """Try one proposed route alongside the real backlog without changing queue state."""
    jobs = {**config["jobs"], name: job}
    if job["depends_on"].keys() - jobs.keys():
        return {"decision": "hold", "reasons": ["dependency outside managed catalogue"]}
    trial = {**config, "jobs": jobs, "cycle_holds": planning.blocked_graph(jobs, schedule)}
    row = state.get(name, {})
    if row.get("state") in queue.RUNNING | {"uncertain"} or systemd.busy(units[name]):
        return queue.decision(name, job, trial, state, units, resources,
                              queue.occupied(jobs, units, state), schedule, now)
    if row.get("state") not in {"queued", "retry_wait"}:
        # Keep pause and cooldown state. Never add a request to the live queue.
        state = {**state, name: {**row, "state": "queued", "requested_at": now}}
        state[name].pop("queue_deadline_at", None)
    for candidate, decision in queue.admission_order(trial, state, units, resources, schedule, now):
        if candidate == name:
            return decision
    return {"decision": "hold", "reasons": ["candidate unavailable"]}


def apply_predictions(config, jobs, snapshot, schedule, now):
    state = snapshot["jobs"]
    units = snapshot["units"].copy()
    active = queue.occupied(config["jobs"], units, state)
    candidates = {**config["jobs"], **config["shadow_jobs"]}
    for item in jobs:
        name = item["unit"]
        if (config["shadow_prefix"] and name.startswith(config["shadow_prefix"])
                and any(t["active"] == "active" for t in item["timers"])):
            candidates.setdefault(name, queue.JOB_DEFAULTS)
            units.setdefault(name, item["systemd"])
    live = {k: v for k, v in candidates.items() if units.get(k, {}).get("LoadState") == "loaded"}
    draining = any(name not in config["jobs"] and row["state"] in queue.RUNNING for name, row in state.items())
    config = {**config, "draining": draining, "cycle_holds": planning.blocked_graph(config["jobs"], schedule)}
    proposed = {**config, "jobs": live, "cycle_holds": planning.blocked_graph(live, schedule)}
    simultaneous = dict(queue.admission_order(proposed, state, units,
                                               snapshot["resources"], schedule, now, simultaneous=True))
    simulated = queue.occupied(live, units, state)
    for item in jobs:
        name = item["unit"]
        if name not in candidates:
            continue
        if name not in live:
            item["shadow"] = {"decision": "hold", "reasons": ["unit unavailable"]}
            continue
        job = live[name]
        item["policy"] = job
        # A proposed policy must never become part of the production gate.
        managed = item["managed"]
        context = config if managed else proposed
        item["shadow"] = queue.decision(name, job, context, state, units, snapshot["resources"],
                                        active if managed else simulated, schedule, now)
        item["shadow"]["simultaneous"] = simultaneous[name]
        if name in config["shadow_jobs"]:
            item["shadow"]["single_handover"] = single_handover(
                name, job, config, state, units, snapshot["resources"], schedule, now)


def preview(directory, config, now, record=False):
    data = collect(directory, config, now, include_journal=False)
    decisions = {j["unit"]: j["shadow"] for j in data["jobs"] if "shadow" in j}
    if record:
        with queue.locked(directory, "shadow") as (path, summary):
            for name, result in decisions.items():
                entry = summary.setdefault(name, {"since": now})
                minute = now // 60
                if entry.get("minute", -1) >= minute:
                    continue
                key = result["decision"]
                entry[key] = entry.get(key, 0) + 1
                entry.update(minute=minute, at=now, last=result)
            queue.save(path, {key: value for key, value in summary.items() if value["at"] > now - 14 * 86400})
    return {"host": data["host"], "checked_at": now, "decisions": decisions}
