"""Discover systemd jobs and associate timer triggers with their work."""

import json
import re
import socket
import time

from . import queue, systemd


TIMER_PROPERTIES = ("Id", "Description", "Unit", "ActiveState", "UnitFileState",
                    "TimersCalendar", "TimersMonotonic", "RandomizedDelayUSec")
SERVICE_PROPERTIES = (*systemd.PROPERTIES, "Description", "Transient", "ExecMainStartTimestamp", "ExecMainExitTimestamp")
SCHEDULE = re.compile(r"{ (On\w+?)=(.*?) ; next_elapse=")
TIMER_REQUEST = "jobharbour-request@"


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


def collect(directory, config, now=None):
    now = int(time.time()) if now is None else now
    snapshot = queue.report(directory, config, now)
    schedule = {
        row["unit"]: row for row in json.loads(systemd.systemctl("list-timers", "--all", "--output=json"))
    }
    names = identifiers(systemd.systemctl("list-unit-files", "--type=timer", "--no-legend", "--plain"))
    # Templates alone have no schedule. The running instances are in list-timers.
    names = {name for name in names | schedule.keys() if queue.UNIT.fullmatch(name) and not name.endswith("@.timer")}
    timers = {}
    for unit, values in describe(names, TIMER_PROPERTIES).items():
        row = {key: entries[-1] for key, entries in values.items()}
        trigger = row.get("Unit", "") or schedule.get(unit, {}).get("activates", "")
        if not trigger.endswith(".service"):
            continue
        service = trigger.removeprefix(TIMER_REQUEST)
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
    names = {name for name in active | timers.keys() | snapshot["units"].keys()
             if queue.UNIT.fullmatch(name) and name.endswith(".service")}
    reported = describe(names, SERVICE_PROPERTIES)
    jobs = []
    for unit in sorted(names):
        row = {key: values[-1] for key, values in reported.get(unit, {}).items()}
        state = snapshot["jobs"].get(unit, {})
        managed = unit in config["jobs"]
        service_timers = timers.get(unit, [])
        # Ignore the internal submission instances. Their real workload already owns the row.
        if unit.startswith(TIMER_REQUEST) and not managed:
            continue
        failures = row.get("ActiveState") == "failed"
        running = row.get("ActiveState") in {"active", "activating", "reloading"} or state.get("state") in queue.RUNNING
        jobs.append({
            "unit": unit, "description": description(row), "managed": managed,
            "queue": state, "policy": config["jobs"].get(unit), "timers": service_timers,
            "state": "running" if running else "failed" if failures else "scheduled" if service_timers else "idle",
            "systemd": {key: value for key, value in row.items() if key != "Description"},
        })
    return {"host": socket.gethostname(), "checked_at": now, "resources": snapshot["resources"], "jobs": jobs}
