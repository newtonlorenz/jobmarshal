"""Read-only decisions for an operator's monitoring hook."""

from datetime import datetime
import re

from . import outcomes, queue, systemd, telemetry
from .inventory import TIMER_REQUEST


def health_checks(required, max_age):
    if not required or not 1 <= max_age <= 86400:
        raise ValueError("supply required checks and a valid age")
    checks = []
    for spec in required:
        unit, _, key = spec.partition("/")
        if (not queue.unit_list([unit]) or not unit.endswith(".service")
                or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,100}", key)):
            raise ValueError("invalid health check")
        if (unit, key) not in checks:
            checks.append((unit, key))

    return checks


def check_health(advice, path, required, max_age, units):
    """Attach selected external checks without importing free text or changing queue outcomes."""
    if not path:
        raise ValueError("supply a health report")
    checks = health_checks(required, max_age)
    report = {}
    reason = "unavailable"
    try:
        data = outcomes.read_object(path, outcomes.signature(path.lstat()), limit=1024 * 1024)
        checked = datetime.fromisoformat(data["checked_at"].replace("Z", "+00:00"))
        if checked.tzinfo is None or not isinstance(data["findings"], list):
            raise ValueError("invalid health report")
        age = advice["checked_at"] - checked.timestamp()
        if not data.get("host") or data["host"] != advice["host"]:
            reason = "wrong_host"
        elif 0 <= age <= max_age:
            for finding in data["findings"]:
                key = finding["key"]
                state = finding.get("state")
                report[key] = state if key not in report and state in ("ok", "alert") else "unknown"
            reason = "missing"
        else:
            reason = "future" if age < 0 else "stale"
    except (OSError, ValueError, TypeError, AttributeError, KeyError, OverflowError, RecursionError):
        report.clear()

    advice["health"] = []
    unknown = False
    for unit, key in checks:
        state = report.get(key, reason) if unit in units else "missing_unit"
        row = {"unit": unit, "key": key, "state": state}
        advice["health"].append(row)
        if state != "ok":
            unknown |= state != "alert"
            advice["issues"].append({**row, "problem": "output_alert" if state == "alert" else "output_unknown",
                                     "guidance": "Inspect the source check and output before intervening."})
    return unknown


def action(row, now, max_wait):
    if specific := outcomes.advice(row, now):
        return specific
    state = row.get("state", "idle")
    if state == "uncertain":
        return "inspect_receipt", "Check the journal and workload output before resolving. Do not resubmit."
    if state == "failed":
        return "inspect_failure", "Inspect the exit status and journal before considering another attempt."
    if state in queue.RUNNING:
        durations = row.get("successful_durations", [])
        if len(durations) >= 3 and now - row["started_at"] > max(300, 2 * max(durations)):
            return "inspect_progress", "Runtime exceeds twice the recent maximum. Check progress without restarting."
        return "wait", "An attempt is in flight. Leave it running."
    if row.get("paused"):
        return "paused", "Respect the operator pause."
    if state in {"queued", "retry_wait"}:
        if "cyclic dependency" in (row.get("reason") or ""):
            return "inspect_policy", "Check protected timer targets and prerequisites for a cycle."
        # A long programmed backoff is intentional. Count only the overdue portion.
        ready = row.get("retry_at", row["requested_at"])
        if now - ready >= max_wait:
            return "inspect_wait", "Check the blocking condition and dispatcher. Do not bypass the queue."
        return "wait", "JobMarshal will recheck eligibility. Do not submit a duplicate."
    if state == "succeeded":
        return "verify_output", "The service exited successfully. Verify the workload's own completion receipt."
    if state == "idle":
        return "idle", "No request is outstanding."
    raise ValueError("unrecognised queue state")


def assess(snapshot, expected, max_wait, *, legacy=False):
    name = "jobharbour" if legacy else "jobmarshal"
    request_prefix = "jobharbour-request@" if legacy else TIMER_REQUEST
    if max_wait < 1:
        raise ValueError("max-wait must be positive")
    now = snapshot["checked_at"]
    jobs = {job["unit"]: job for job in snapshot["jobs"]}
    managed = {name: job for name, job in jobs.items() if job["managed"]}
    issues = telemetry.issues(snapshot)
    decisions = []
    dispatcher = jobs.get(f"{name}.service", {})
    if not any(t["unit"] == f"{name}.timer" and t["active"] == "active"
               for t in dispatcher.get("timers", [])):
        issues.append({"unit": f"{name}.timer", "problem": "dispatcher_timer_inactive"})
    if dispatcher.get("state") == "failed":
        issues.append({"unit": f"{name}.service", "problem": "dispatcher_failed"})
    for unit, job in jobs.items():
        state = job.get("queue", {}).get("state")
        if not job["managed"] and state in queue.RUNNING | {"queued", "uncertain", "retry_wait"}:
            issues.append({"unit": unit, "problem": "unmanaged_request", "state": state,
                           "guidance": "Inspect the previous policy and output. Restore ownership before recovery."})
    for unit in sorted(set(expected) - managed.keys()):
        issues.append({"unit": unit, "problem": "expected_job_unmanaged"})
    for unit, job in sorted(managed.items()):
        row = job["queue"]
        if row.get("log_error"):
            issues.append({"unit": unit, "problem": "decision_log_unavailable",
                           "guidance": "Check free space and decision storage. Do not replay the workload."})
        if not job["systemd"] or not systemd.managed(job["systemd"]):
            issues.append({"unit": unit, "problem": "incompatible_service"})
        if job["state"] == "failed" and row.get("state", "idle") in {"idle", "succeeded"}:
            issues.append({"unit": unit, "problem": "untracked_service_failure"})
        for timer in job["timers"]:
            if timer["active"] == "active" and timer["target"] != request_prefix + unit:
                issues.append({"unit": timer["unit"], "problem": "bypasses_queue"})
        policy = job.get("policy") or {}
        recurring = (policy.get("after_completion_seconds") or policy.get("after_start_seconds")) and (
            row.get("requested_at") is not None or policy.get("boot_delay_seconds") is not None
            or policy.get("first_delay_seconds") is not None)
        limit = policy.get("freshness_seconds", 0)
        proof = row.get("last_verified_at")
        run = row.get("last_run", {})
        if proof is None and run.get("verification") == "verified":
            proof = run.get("completed_at")
        age = now - proof if type(proof) is int and 0 < proof <= now else None
        if limit and (age is None or age > limit):
            issues.append({"unit": unit, "problem": "output_age_unknown" if age is None else "stale_output",
                           "age_seconds": age, "limit_seconds": limit,
                           "guidance": "Check the last verified output and blockers before taking action."})
        deadline = policy.get("max_queue_seconds")
        if (deadline and row.get("state") == "queued" and not row.get("paused")
                and (row.get("queue_deadline_at") or now > row["requested_at"] + deadline)):
            issues.append({"unit": unit, "problem": "queue_deadline_missed",
                           "at": row["requested_at"] + deadline})
        if unit in expected and not recurring and not any(t["active"] == "active" and t["target"] == request_prefix + unit
                                        for t in job["timers"]):
            issues.append({"unit": unit, "problem": "no_active_request_timer"})
        code, message = action(row, now, max_wait)
        if code.startswith("inspect_"):
            issues.append({"unit": unit, "problem": code})
        events = row.get("events", [])
        decisions.append({
            "unit": unit, "state": row.get("state", "idle"), "paused": row.get("paused", False),
            "hold_sample": row.get("hold_sample"), "wait_by_reason": row.get("wait_by_reason", {}),
            "output_age_seconds": age,
            "overdue_seconds": max(0, age - limit) if limit and age is not None else None,
            "sequence": events[-1]["sequence"] if events else None,
            "action": code, "guidance": message, "reason": row.get("reason"),
            "totals": row.get("totals", {}), "daily": row.get("daily", {}),
            "batch_size": row.get("batch_size"), "cooldown_until": row.get("cooldown_until"),
            "attempt": row.get("attempts", 0), "retry_at": row.get("retry_at"),
            "exit_status": row.get("exit_status"), "last_run": row.get("last_run"),
        })
    return {"host": snapshot["host"], "checked_at": now, "issues": issues, "decisions": decisions,
            "incidents": snapshot.get("incidents", []), "journal": snapshot.get("journal"),
            "shadow_summary": snapshot.get("shadow_summary", {}),
            "recommendations": snapshot.get("recommendations", []), "trials": snapshot.get("trials", {})}
