"""Classify systemd outcomes and verify optional, job-owned completion receipts."""

import fnmatch
import json
import os
import stat
from pathlib import Path


DEFAULTS = {
    "receipt": None,
    "deferred_exit_codes": [],
    "failure_threshold": 0,
    "cooldown_seconds": 900,
}
JSON_LIMIT = 65536
MAX_ENTRIES = 10000


def validate(job):
    codes = job["deferred_exit_codes"]
    threshold = job["failure_threshold"]
    cooldown = job["cooldown_seconds"]
    if (not isinstance(codes, list) or any(type(code) is not int or not 1 <= code <= 255 for code in codes)
            or set(codes).intersection(job["retry_exit_codes"])):
        raise ValueError("deferred_exit_codes must be distinct from retry_exit_codes and in 1..255")
    if type(threshold) is not int or not 0 <= threshold <= 100:
        raise ValueError("failure_threshold must be in 0..100")
    if type(cooldown) is not int or not 1 <= cooldown <= 86400:
        raise ValueError("cooldown_seconds must be in 1..86400")
    spec = job["receipt"]
    if spec is None:
        return
    if not isinstance(spec, dict) or spec.keys() - {"path", "min_bytes", "json_equals"}:
        raise ValueError("invalid receipt settings")
    path = spec.get("path")
    if (not isinstance(path, str) or not path.startswith("/") or "\0" in path or path.endswith(("/", "/."))
            or ".." in Path(path).parts or any(c in str(Path(path).parent) for c in "*?[") or "**" in path):
        raise ValueError("use an absolute receipt path with wildcards only in the filename")
    minimum = spec.get("min_bytes", 1)
    if type(minimum) is not int or not 1 <= minimum <= 2**63 - 1:
        raise ValueError("min_bytes must be a positive integer")
    if "json_equals" in spec:
        fields = spec["json_equals"]
        if (minimum > JSON_LIMIT or not isinstance(fields, dict) or not fields
                or any(not isinstance(key, str) or not key or type(value) not in (str, bool, int)
                       for key, value in fields.items())):
            raise ValueError("json_equals requires named string, integer or boolean fields and a small receipt")


def signature(info):
    return [info.st_mtime_ns, info.st_dev, info.st_ino, info.st_size]


def latest(spec):
    """Select the newest regular output before checking size or contents."""
    path = Path(spec["path"])
    if not any(c in path.name for c in "*?["):
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None, None
        return (path, signature(info)) if stat.S_ISREG(info.st_mode) else (None, None)
    newest, stamp = None, None
    with os.scandir(path.parent) as entries:
        for index, entry in enumerate(entries):
            if index >= MAX_ENTRIES:
                raise ValueError("receipt directory too large")
            if not fnmatch.fnmatchcase(entry.name, path.name):
                continue
            info = entry.stat(follow_symlinks=False)
            if stat.S_ISREG(info.st_mode) and (stamp is None or signature(info) > stamp):
                newest, stamp = Path(entry.path), signature(info)
    return newest, stamp


def prepare(row, job, now):
    """Persist this attempt's evidence baseline alongside the dispatch intent."""
    spec = job.get("receipt")
    row.pop("receipt_baseline", None)
    if spec:
        try:
            _, stamp = latest(spec)
        except (OSError, ValueError):
            # An inaccessible baseline cannot later prove that an output is new.
            stamp = "unavailable"
        row["receipt_baseline"] = {"spec": spec, "stamp": stamp, "since": now}


def matches(path, stamp, fields):
    if stamp[-1] > JSON_LIMIT:
        return False
    # Refuse symlinks and avoid blocking on a FIFO swapped in after lstat.
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or signature(info) != stamp:
            return False
        raw = stream.read(JSON_LIMIT + 1)
        if len(raw) != stamp[-1] or signature(os.fstat(stream.fileno())) != stamp:
            return False
    obj = json.loads(raw)
    return isinstance(obj, dict) and all(
        type(obj.get(key)) is type(value) and obj[key] == value for key, value in fields.items()
    )


def verify(spec, baseline, now):
    if not spec or not baseline or baseline["spec"] != spec or baseline["stamp"] == "unavailable":
        return "receipt baseline unavailable or policy changed"
    try:
        path, stamp = latest(spec)
        if stamp is None:
            return "receipt missing"
        previous = baseline["stamp"]
        if (previous and stamp[0] <= previous[0]) or not baseline["since"] <= stamp[0] // 10**9 <= now:
            return "receipt unchanged or outside the run window"
        if stamp[-1] < spec.get("min_bytes", 1):
            return "receipt smaller than required"
        if "json_equals" in spec and not matches(path, stamp, spec["json_equals"]):
            return "receipt fields did not match"
    except (OSError, ValueError, RecursionError):
        return "receipt unreadable or invalid"
    return None


def complete(row, job, unit, now):
    """Reconcile one ended attempt. Never replay a possibly completed effect."""
    run = row["last_run"]
    result, code = run["result"], run["exit_status"]
    exited = unit.get("ExecMainCode") == "1" and unit.get("ExecMainStatus") not in (None, "")
    baseline = row.pop("receipt_baseline", None)
    row.pop("retry_at", None)
    if exited and result in {"success", "exit-code"} and code in job["deferred_exit_codes"]:
        run.update(verification="deferred", classification="deferred")
        row.update(state="deferred", reason=f"job deferred with exit {code}")
        return
    if exited and result == "success" and code == 0:
        spec = job["receipt"]
        if spec or baseline:
            issue = verify(spec, baseline, now)
            if issue:
                run.update(verification="unverified", classification="receipt")
                row.update(state="uncertain", reason=issue)
                return
        run.update(verification="verified" if spec else "exit_only", classification="success")
        duration = run["duration_seconds"]
        if duration is not None:
            row["successful_durations"] = [*row.get("successful_durations", []), duration][-8:]
        row.update(state="succeeded", reason="receipt verified" if spec else "systemd exited successfully")
        row.pop("cooldown_until", None)
        row.pop("consecutive_failures", None)
        return
    retryable = exited and result == "exit-code" and code in job["retry_exit_codes"]
    classification = {
        "timeout": "timeout", "oom-kill": "oom_kill", "signal": "signal",
        "core-dump": "signal", "resources": "resources", "start-limit-hit": "start_limit",
        "exit-code": "application", "success": "unexpected_exit",
    }.get(result, "systemd")
    run.update(verification="failed", classification="retryable_exit" if retryable else classification)
    if retryable and row["attempts"] < job["max_attempts"]:
        delay = min(86400, job["retry_delay_seconds"] * 2 ** (row["attempts"] - 1))
        row.update(state="retry_wait", reason=f"retryable exit {code}", retry_at=now + delay)
        return
    row.update(state="failed", reason=f"systemd result: {result or 'unknown'}, status {code}")
    row["consecutive_failures"] = row.get("consecutive_failures", 0) + 1
    if job["failure_threshold"] and row["consecutive_failures"] >= job["failure_threshold"]:
        row["cooldown_until"] = now + job["cooldown_seconds"]


def advice(row, now):
    """Return specific agent guidance, leaving generic states to the agent."""
    state = row.get("state")
    run = row.get("last_run", {})
    if state == "failed":
        guidance = {
            "timeout": "Check progress, dependency latency and lock waits before changing the timeout.",
            "oom_kill": "Check peak usage and memory pressure. Reduce batch size before retrying.",
            "resources": "Check host and cgroup capacity before retrying.",
            "start_limit": "Check repeated start failures and systemd rate limits.",
            "signal": "Check shutdown and interruption evidence before any replay.",
            "retryable_exit": "Attempts exhausted. Investigate the dependency before retrying.",
        }.get(run.get("classification"))
        if guidance:
            return "inspect_failure", guidance
    if state == "uncertain" and run.get("verification") == "unverified":
        return "inspect_receipt", "Check the output and producer before resolving. Never replay blindly."
    if row.get("paused"):
        return None
    if state == "queued" and row.get("cooldown_until", 0) > now:
        return "wait", "Repeated failures triggered a cooldown. Investigate the cause before it expires."
    if state == "deferred":
        return "deferred", "No completed work was reported. Check the next scheduled opportunity."
    if state == "succeeded" and run.get("verification") == "verified":
        return "verified", "The configured workload receipt passed its checks."
    return None
