"""Move the parallel limit between fixed bounds using observed memory pressure."""

from . import evidence

GROW_AFTER = 300
SHRINK_AFTER = 60
FILE = "capacity"


def validate(settings, ceiling):
    if settings is None:
        return
    if (not isinstance(settings, dict) or set(settings) != {"min", "max_memory_full_avg60"}
            or type(settings["min"]) is not int or not 1 <= settings["min"] <= ceiling
            or type(settings["max_memory_full_avg60"]) not in (int, float)
            or not 0 < settings["max_memory_full_avg60"] <= 100):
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


def current(directory, config):
    """An absent or damaged record starts from the safe end of the range."""
    settings = config.get("adaptive_parallel")
    if settings is None:
        return config["max_parallel"]
    return min(config["max_parallel"], max(settings["min"], read(directory).get("limit", settings["min"])))


def only_blocker(reasons):
    """More slots cannot help work that something else also holds."""
    return bool(reasons) and set(reasons) <= {"parallel limit", "another managed job is active"}


def adjust(config, saved, pressure, now, *, limited, memory_failure=False):
    """Halve under pressure. Add one only after a job was held by the limit itself."""
    settings = config["adaptive_parallel"]
    low, high = settings["min"], config["max_parallel"]
    limit = min(high, max(low, saved.get("limit", low)))
    # A clock that stepped backwards must not postpone relief.
    since = now - saved.get("changed_at", 0)
    since = since if since >= 0 else GROW_AFTER
    # Two checks within one second see the same finished run.
    memory_failure = memory_failure and since > 0
    threshold = settings["max_memory_full_avg60"]
    proposed, reason = limit, None
    if memory_failure or (pressure is not None and pressure > threshold):
        if memory_failure or since >= SHRINK_AFTER:
            proposed = max(low, limit // 2)
            reason = "memory kill" if memory_failure else "memory pressure"
    elif limited and pressure is not None and pressure <= threshold / 2 and since >= GROW_AFTER:
        proposed, reason = min(high, limit + 1), "work held by the parallel limit"
    if proposed == limit:
        return {**saved, "limit": limit}
    event = {"at": now, "from": limit, "to": proposed, "reason": reason, "memory_full_avg60": pressure}
    return {"limit": proposed, "changed_at": now, "changes": [*saved.get("changes", []), event][-32:]}
