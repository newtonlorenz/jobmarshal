"""Classify systemd outcomes and verify optional, job-owned completion receipts."""

import fnmatch
import json
import os
import stat
from pathlib import Path


DEFAULTS = {
    "receipt": None,
    "replay_safe": True,
    "supersede_uncertain": False,
    "deferred_exit_codes": [],
    "failure_threshold": 0,
    "cooldown_seconds": 900,
}
CONTRACT = "jobmarshal/v1"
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
    if type(job["replay_safe"]) is not bool:
        raise ValueError("replay_safe must be a boolean")
    if type(job["supersede_uncertain"]) is not bool or (job["supersede_uncertain"] and not job["replay_safe"]):
        raise ValueError("supersede_uncertain requires a replay-safe job")
    if not job["replay_safe"] and (
            not isinstance(spec, dict) or spec.get("contract") != CONTRACT or codes
            or job["retry_exit_codes"] or job["max_attempts"] != 1):
        raise ValueError("external effects require jobmarshal/v1 and no automatic retries or deferrals")
    if spec is None:
        return
    if not isinstance(spec, dict) or spec.keys() - {"path", "min_bytes", "json_equals", "contract"}:
        raise ValueError("invalid receipt settings")
    path = spec.get("path")
    if (not isinstance(path, str) or not path.startswith("/") or "\0" in path or path.endswith(("/", "/."))
            or ".." in Path(path).parts or any(c in str(Path(path).parent) for c in "*?[") or "**" in path):
        raise ValueError("use an absolute receipt path with wildcards only in the filename")
    minimum = spec.get("min_bytes", 1)
    if type(minimum) is not int or not 1 <= minimum <= 2**63 - 1:
        raise ValueError("min_bytes must be a positive integer")
    if "contract" in spec and (spec["contract"] != CONTRACT or minimum > JSON_LIMIT):
        raise ValueError("unsupported receipt contract or excessive minimum size")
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
        row["receipt_baseline"] = {"spec": spec, "stamp": stamp, "since": now,
                                   "replay_safe": job["replay_safe"]}


class ReceiptError(ValueError):
    """Only these fixed diagnostics may leave the verifier."""


def unique_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ReceiptError("duplicate receipt field")
    return obj


def read_object(path, stamp, *, limit=JSON_LIMIT):
    if stamp[-1] > limit:
        raise ReceiptError("receipt is too large")
    # Refuse symlinks and avoid blocking on a FIFO swapped in after lstat.
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or signature(info) != stamp:
            raise ReceiptError("receipt changed during verification")
        raw = stream.read(limit + 1)
        if len(raw) != stamp[-1] or signature(os.fstat(stream.fileno())) != stamp:
            raise ReceiptError("receipt changed during verification")
    obj = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(obj, dict):
        raise ReceiptError("expected a receipt object")
    return obj


def check_contract(obj, row, unit, retry):
    boot = row.get("boot")
    started = int(unit.get("ExecMainStartTimestampMonotonic") or 0)
    if (obj.get("schema") != CONTRACT or not boot or obj.get("boot_id") != boot
            or not unit.get("Id") or obj.get("unit") != unit["Id"]
            or started <= 0 or type(obj.get("started_us")) is not int or obj["started_us"] != started):
        raise ReceiptError("receipt did not identify this attempt")

    status = obj.get("status")
    if retry:
        delay = obj.get("retry_after_seconds")
        if (status != "retry" or obj.get("no_effect") is not True
                or "committed" in obj or "committed_cursor" in obj
                or type(delay) is not int or not 1 <= delay <= 86400):
            raise ReceiptError("retry safety or delay not established")
        return delay
    if status not in ("complete", "no_work") or "retry_after_seconds" in obj or "no_effect" in obj:
        raise ReceiptError("receipt reported incomplete work")
    for field in ("selected", "committed", "failed", "input_cursor", "committed_cursor"):
        if type(obj.get(field)) is not int or not 0 <= obj[field] < 2**63:
            raise ReceiptError("invalid receipt counts or cursors")
    if obj["failed"] or obj["committed"] != obj["selected"] or obj["committed_cursor"] != obj["input_cursor"]:
        raise ReceiptError("receipt reports uncommitted work")
    if status == "no_work":
        reason = obj.get("reason")
        if obj["selected"] or not isinstance(reason, str) or not reason.strip():
            raise ReceiptError("unexplained empty run")
    elif not obj["selected"]:
        raise ReceiptError("empty run requires explicit no_work")
    return {"work_status": status, "committed": obj["committed"]}


def verify(spec, baseline, now, row, unit, retry=False):
    if not spec or not baseline or baseline["spec"] != spec or baseline["stamp"] == "unavailable":
        raise ReceiptError("receipt baseline unavailable or policy changed")
    path, stamp = latest(spec)
    if stamp is None:
        raise ReceiptError("receipt missing")
    previous = baseline["stamp"]
    if (previous and stamp[0] <= previous[0]) or not baseline["since"] <= stamp[0] // 10**9 <= now:
        raise ReceiptError("receipt unchanged or outside the run window")
    if stamp[-1] < spec.get("min_bytes", 1):
        raise ReceiptError("receipt smaller than required")
    if "json_equals" in spec or "contract" in spec:
        obj = read_object(path, stamp)
        if any(type(obj.get(key)) is not type(value) or obj[key] != value
               for key, value in spec.get("json_equals", {}).items()):
            raise ReceiptError("receipt fields did not match")
        if "contract" in spec:
            return check_contract(obj, row, unit, retry)


def uncertain(row, reason, classification="receipt"):
    row["last_run"].update(verification="unverified", classification=classification)
    row.update(state="uncertain", reason=reason)


def complete(row, job, unit, now):
    """Reconcile one ended attempt. Never replay a possibly completed effect."""
    run = row["last_run"]
    result, code = run["result"], run["exit_status"]
    exited = unit.get("ExecMainCode") == "1" and unit.get("ExecMainStatus") not in (None, "")
    baseline = row.pop("receipt_baseline", None)
    row.pop("retry_at", None)
    spec = job["receipt"]
    success = exited and result == "success" and code == 0
    retryable = exited and result == "exit-code" and code in job["retry_exit_codes"]
    original = (baseline or {}).get("spec") or {}
    if (not job["replay_safe"] or not (baseline or {}).get("replay_safe", True)) and not success:
        return uncertain(row, "external effect requires reconciliation", "ambiguous_effect")
    if (original.get("contract") or (spec or {}).get("contract")) and original != spec:
        return uncertain(row, "receipt contract changed during dispatch")
    if exited and result in {"success", "exit-code"} and code in job["deferred_exit_codes"]:
        run.update(verification="deferred", classification="deferred")
        row.update(state="deferred", reason=f"job deferred with exit {code}")
        return
    evidence = None
    if (success and (spec or baseline)) or (retryable and original.get("contract")):
        try:
            evidence = verify(spec, baseline, now, row, unit, retry=retryable)
        except ReceiptError as error:
            return uncertain(row, str(error))
        except (OSError, ValueError, RecursionError):
            return uncertain(row, "receipt unreadable or invalid")
    if success:
        if evidence:
            run.update(evidence)
        run.update(verification="verified" if spec else "exit_only", classification="success")
        duration = run["duration_seconds"]
        if duration is not None:
            row["successful_durations"] = [*row.get("successful_durations", []), duration][-8:]
        row.update(state="succeeded", reason="receipt verified" if spec else "systemd exited successfully")
        row.pop("cooldown_until", None)
        row.pop("consecutive_failures", None)
        return
    classification = {
        "timeout": "timeout", "oom-kill": "oom_kill", "signal": "signal",
        "core-dump": "signal", "resources": "resources", "start-limit-hit": "start_limit",
        "exit-code": "application", "success": "unexpected_exit",
    }.get(result, "systemd")
    run.update(verification="failed", classification="retryable_exit" if retryable else classification)
    if retryable and evidence:
        # Keep provider pacing across the last attempt and the next request.
        row["cooldown_until"] = max(row.get("cooldown_until", 0), now + evidence)
    if retryable and row["attempts"] < job["max_attempts"]:
        delay = min(86400, job["retry_delay_seconds"] * 2 ** (row["attempts"] - 1))
        row.update(state="retry_wait", reason=f"retryable exit {code}", retry_at=now + max(delay, evidence or 0))
        return
    row.update(state="failed", reason=f"systemd result: {result or 'unknown'}, status {code}")
    row["consecutive_failures"] = row.get("consecutive_failures", 0) + 1
    if job["failure_threshold"] and row["consecutive_failures"] >= job["failure_threshold"]:
        row["cooldown_until"] = max(row.get("cooldown_until", 0), now + job["cooldown_seconds"])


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
    if state == "uncertain" and run.get("classification") == "ambiguous_effect":
        return "inspect_receipt", "Reconcile delivery with the provider before resolving. Never replay blindly."
    if state == "uncertain" and run.get("verification") == "unverified":
        return "inspect_receipt", "Check the output and producer before resolving. Never replay blindly."
    if row.get("paused"):
        return None
    if state == "queued" and row.get("cooldown_until", 0) > now:
        return "wait", "Respect the provider or failure cooldown. Check the cause before it expires."
    if state == "deferred":
        return "deferred", "No completed work was reported. Check the next scheduled opportunity."
    if state == "succeeded" and run.get("verification") == "verified":
        return "verified", "The configured workload receipt passed its checks."
    return None
