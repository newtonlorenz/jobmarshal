"""Private per-operator control history, separate from workload authority."""

import os
import secrets
import time
from pathlib import Path

from . import queue


def audit(directory, action, host, unit, reason, execute, resolution=None):
    """Persist intent before the call. Missing confirmation is never permission to replay."""
    identity = secrets.token_hex(12)
    entry = {"id": identity, "resolution_id": resolution, "host": host, "unit": unit, "action": action,
             "operator_uid": os.getuid(), "reason": reason, "at": int(time.time())}
    with queue.locked(Path(directory), "controls") as (path, data):
        events = data.setdefault("actions", [])
        events.append({**entry, "result": "pending"})
        del events[:-1000]
        queue.save(path, data)
    try:
        result = execute()
    except Exception:
        finish(directory, identity, "unconfirmed")
        raise
    finish(directory, identity, "acknowledged")
    return result


def finish(directory, identity, result):
    try:
        with queue.locked(Path(directory), "controls") as (path, data):
            for entry in reversed(data["actions"]):
                if entry["id"] == identity:
                    entry.update(result=result, finished_at=int(time.time()))
                    queue.save(path, data)
                    return
            raise ValueError("control record rotated")
    except (OSError, ValueError, KeyError) as error:
        raise ValueError("Control outcome unconfirmed. Inspect the queue before any further action.") from error
