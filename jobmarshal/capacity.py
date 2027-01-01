"""Move the parallel limit between fixed bounds using observed resource pressure."""

from . import evidence

GROW_AFTER = 300
SHRINK_AFTER = 60
FILE = "capacity"
PRESSURES = {"memory_full_avg60": "memory pressure", "io_full_avg60": "I/O pressure",
             "cpu_some_avg60": "CPU pressure"}


def percentage(value):
    return type(value) in (float, int) and 0 <= value <= 100


def validate(settings, ceiling):
    if settings is None:
        return
    options = {"max_" + key for key in PRESSURES}
    if (not isinstance(settings, dict) or not {"min", "max_memory_full_avg60"} <= settings.keys()
            or settings.keys() - options - {"min"}
            or type(settings["min"]) is not int or not 1 <= settings["min"] <= ceiling
            or any(not percentage(settings[k]) or not settings[k] for k in options & settings.keys())):
        raise ValueError("invalid adaptive_parallel settings")


def read(directory):
    saved = evidence.load(directory / f"{FILE}.json")
    if not isinstance(saved, dict) or type(saved.get("limit")) is not int or not evidence.bounded(saved["limit"]):
        return {}
    changed, changes = saved.get("changed_at"), saved.get("changes")
    return {"limit": saved["limit"], "changed_at": changed if type(changed) is int and evidence.bounded(changed) else 0,
            "changes": [c for c in changes if isinstance(c, dict) and type(c.get("at")) is int
                        and type(c.get("from")) is int and type(c.get("to")) is int]
            if isinstance(changes, list) else []}


def current(directory, config, resources=None, now=None):
    """An absent or damaged record starts from the safe end of the range."""
    settings = config.get("adaptive_parallel")
    if settings is None:
        return config["max_parallel"]
    saved = read(directory)
    if resources is not None and now is not None:
        # Apply relief to this burst. Persist it after dispatch with the
        # normal tuning pass, which also knows whether demand justifies growth.
        return adjust(config, saved, resources.get("memory_full_avg60"), now,
                      limited=False, resources=resources)["limit"]
    return min(config["max_parallel"], max(settings["min"], saved.get("limit", settings["min"])))


def only_blocker(reasons):
    """More slots cannot help work that something else also holds."""
    return bool(reasons) and set(reasons) <= {"parallel limit", "another managed job is active"}


def adjust(config, saved, pressure, now, *, limited, memory_failure=False, resources=None):
    """Halve under pressure. Add one only after a job was held by the limit itself."""
    settings = config["adaptive_parallel"]
    low, high = settings["min"], config["max_parallel"]
    limit = min(high, max(low, saved.get("limit", low)))
    # A clock that stepped backwards must not postpone relief.
    since = now - saved.get("changed_at", 0)
    since = since if since >= 0 else GROW_AFTER
    # Two checks within one second see the same finished run.
    memory_failure = memory_failure and since > 0
    samples = {**(resources or {}), "memory_full_avg60": pressure}
    observed = {}
    low_pressure = True
    reason = "memory kill" if memory_failure else None
    for key, label in PRESSURES.items():
        maximum = settings.get("max_" + key)
        if maximum is None:
            continue
        value = samples.get(key)
        observed[key] = value if percentage(value) else None
        if not percentage(value) or value > maximum / 2:
            low_pressure = False
        if percentage(value) and value > maximum and not reason:
            reason = label
    proposed = limit
    if reason:
        if memory_failure or since >= SHRINK_AFTER:
            proposed = max(low, limit // 2)
    elif limited and low_pressure and since >= GROW_AFTER:
        proposed, reason = min(high, limit + 1), "work held by the parallel limit"
    if proposed == limit:
        return {**saved, "limit": limit}
    event = {"at": now, "from": limit, "to": proposed, "reason": reason, **observed}
    return {"limit": proposed, "changed_at": now, "changes": [*saved.get("changes", []), event][-32:]}
