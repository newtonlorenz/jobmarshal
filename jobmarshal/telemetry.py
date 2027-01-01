"""Read bounded service-manager metadata without reading workload messages."""

from io import BytesIO
from itertools import product
import json
import re
import subprocess


# The manager can emit both UNIT_FAILED and a failed start job for one
# attempt. Count only UNIT_FAILED, including failures after a daemon starts.
UNIT_FAILED = "d9b373ed55a64feb8242e02dbe79a49c"
UNIT_SUCCEEDED = "7ad2d189f7e94e70a38c781354912448"
UNIT_STARTED = "39f53479d3a045ac8e11786248231fbf"
LIMITS = {UNIT_FAILED: 4096, UNIT_STARTED: 20480}
DAY = 86400
GRACE = 300
RESULTS = {
    "timeout": "Check progress, dependency waits and resource pressure before changing the timeout.",
    "exit-code": "Inspect the exit status and workload receipt before deciding whether a retry is safe.",
    "signal": "Check service stops and deployment activity before attributing the signal.",
    "core-dump": "Check crash diagnostics and the deployed version.",
    "oom-kill": "Compare the memory peak with host pressure and the unit's limit.",
    "watchdog": "Check missed health signals and whether the workload is still progressing.",
    "start-limit-hit": "Check the earliest failed attempt before resetting any service limits.",
    "resources": "Check available resources and service manager diagnostics.",
    "protocol": "Check the unit type and startup notification protocol.",
    "other": "Inspect the manager result and workload receipt.",
}


def read_records(message_id, start, end, limit, units=()):
    # Separate budgets keep high-frequency successful jobs from displacing failures.
    command = (
        "journalctl", "--system", "--no-pager", "--quiet", "--reverse", "--output=json",
        "--output-fields=MESSAGE_ID,UNIT,UNIT_RESULT,JOB_TYPE,JOB_RESULT", f"--lines={limit + 1}",
        f"--since=@{start}", f"--until=@{end}", "_PID=1", f"MESSAGE_ID={message_id}",
        *(f"UNIT={name}" for name in sorted(units)),
    )
    return subprocess.run(command, check=True, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, timeout=5).stdout


def read_boundary(start):
    """Check retention without reading any workload text or counting another event."""
    command = (
        "journalctl", "--system", "--no-pager", "--quiet", "--reverse", "--output=json",
        "--output-fields=MESSAGE_ID", "--lines=1", f"--until=@{start}", "_PID=1",
    )
    row = subprocess.run(command, check=True, stdout=subprocess.PIPE,
                         stderr=subprocess.DEVNULL, timeout=2).stdout.strip()
    if not row:
        return None
    stamp = int(json.loads(row)["__REALTIME_TIMESTAMP"])
    if not 0 < stamp <= start * 1_000_000:
        raise ValueError("invalid journal boundary")
    return stamp // 1_000_000


def collect(jobs, now, read=None, boundary=read_boundary):
    """Report observed manager events, never infer workload success from them."""
    names = {job["unit"] for job in jobs}
    names.update(timer["target"] for job in jobs for timer in job.get("timers", []) if timer.get("target"))
    activity = {}
    groups = {}
    start = now - DAY
    journal = {"window_start": start, "window_end": now, "oldest_at": None, "rows": 0,
               "truncated": [], "unavailable": [], "invalid": 0}
    # Give managed services and their request units a separate budget. Keep
    # very large inventories bounded to the original unfiltered fallback
    # instead of risking an oversized journalctl argument list.
    managed = {job["unit"] for job in jobs if job.get("managed")}
    managed.update(names & {"jobmarshal.service", "jobharbour.service"})
    managed.update(timer["target"] for job in jobs if job.get("managed")
                   for timer in job.get("timers", []) if timer.get("target"))
    scopes = [names]
    journal["scoped"] = read is None and 0 < len(names) <= 512
    if journal["scoped"]:
        scopes = [scope for scope in (managed, names - managed) if scope]
    for message_id, scope in product(LIMITS, scopes):
        limit = LIMITS[message_id]
        kind = "failures" if message_id == UNIT_FAILED else "activations"
        try:
            if read is None:
                records = read_records(message_id, start, now, limit, scope if journal["scoped"] else ())
            else:
                records = read(message_id, start, now, limit)
        except (OSError, subprocess.SubprocessError):
            if kind not in journal["unavailable"]:
                journal["unavailable"].append(kind)
            continue
        for index, line in enumerate(BytesIO(records)):
            if index >= limit:
                if kind not in journal["truncated"]:
                    journal["truncated"].append(kind)
                break
            try:
                entry = json.loads(line)
                unit = entry["UNIT"]
                at = int(entry["__REALTIME_TIMESTAMP"]) // 1_000_000
                if not isinstance(unit, str) or entry["MESSAGE_ID"] != message_id or not start <= at <= now:
                    raise ValueError
            except (TypeError, KeyError, ValueError):
                journal["invalid"] += 1
                continue
            journal["rows"] += 1
            oldest = journal["oldest_at"]
            journal["oldest_at"] = at if oldest is None else min(oldest, at)
            if unit not in scope:
                continue
            if message_id == UNIT_STARTED and (entry.get("JOB_TYPE") != "start" or entry.get("JOB_RESULT") != "done"):
                continue
            stats = activity.setdefault(unit, {"activations": 0, "failures": 0,
                                               "last_failure_at": None, "last_activation_at": None})
            stats[kind] += 1
            field = "last_failure_at" if message_id == UNIT_FAILED else "last_activation_at"
            stats[field] = max(stats[field] or 0, at)
            if message_id == UNIT_FAILED:
                result = entry.get("UNIT_RESULT")
                if not isinstance(result, str) or result not in RESULTS:
                    result = "other"
                group = groups.setdefault((unit, result), {"unit": unit, "result": result,
                                                          "count": 0, "last_at": at})
                group["count"] += 1
                group["last_at"] = max(at, group["last_at"])
    journal["coverage"] = "sampled"
    if journal["invalid"] or journal["truncated"] or journal["unavailable"]:
        journal["coverage"] = "partial"
    if not journal["rows"]:
        journal["coverage"] = "unknown"
    journal["boundary"] = "unchecked"
    if journal["coverage"] == "sampled":
        try:
            prior = boundary(start)
            journal["boundary"] = "missing" if prior is None else "observed"
            journal["boundary_at"] = prior
        except (OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError, OverflowError):
            journal["boundary"] = "unavailable"
        if journal["boundary"] != "observed":
            journal["coverage"] = "partial"
    for group in groups.values():
        group["later_activation"] = (activity[group["unit"]]["last_activation_at"] or 0) > group["last_at"]
        group["guidance"] = RESULTS[group["result"]]
    incidents = sorted(groups.values(), key=lambda row: (-row["count"], -row["last_at"], row["unit"], row["result"]))
    return {"incidents": incidents, "activity": activity, "journal": journal}


def timer_issues(job, activity, now):
    """Check queue delivery only where there is evidence of a current managed schedule."""
    row = job.get("queue", {})
    if not job.get("managed") or job.get("state") == "running" or row.get("paused"):
        return
    if row.get("state", "idle") not in {"idle", "succeeded", "failed", "deferred"}:
        # A trigger can coalesce into an existing request, including a retry or uncertain dispatch.
        return
    finished = row.get("finished_at") or 0
    policy = job.get("policy") or {}
    interval = policy.get("after_completion_seconds")
    base = finished
    if policy.get("use_exit_clock"):
        last = row.get("last_run") or {}
        base = last.get("unit_completed_at") or last.get("completed_at") or finished
    due = base + interval if interval and base else None
    if policy.get("after_start_seconds") and finished:
        started = (row.get("last_run") or {}).get("started_at") or finished
        due = max(finished, started + policy["after_start_seconds"])
    if due and now - GRACE > due:
        yield {"unit": job["unit"], "problem": "overdue_recurrence", "at": due,
               "guidance": "Check dispatcher ticks and recurrence policy before issuing another request."}
    for timer in job.get("timers", []):
        target = timer.get("target")
        if timer.get("active") != "active" or target not in (
            "jobmarshal-request@" + job["unit"], "jobharbour-request@" + job["unit"]
        ):
            continue
        # systemctl list-timers reports wall time in microseconds, while the queue stores seconds.
        due = timer.get("next")
        if type(due) is int and 0 < due < (now - GRACE) * 1_000_000:
            yield {"unit": timer["unit"], "problem": "overdue_trigger", "at": due // 1_000_000,
                   "guidance": "Check the timer deadline, accuracy and clock before intervening."}
        last = timer.get("last")
        if type(last) is not int or last <= 0:
            continue
        triggered = last // 1_000_000
        # A timer can keep an earlier direct trigger across a change of ownership.
        # Require a matching submission event, or a previous completed managed run.
        if triggered > now - GRACE or triggered <= max(finished, row.get("requested_at") or 0):
            continue
        stats = activity.get(target, {})
        activation = stats.get("last_activation_at") or 0
        failure = stats.get("last_failure_at") or 0
        if not finished and not triggered <= max(activation, failure) <= triggered + GRACE:
            continue
        yield {"unit": job["unit"], "timer": timer["unit"], "problem": "missing_submission", "at": triggered,
               "guidance": "Check the request service, queue and workload receipt. Do not start a duplicate."}


def issues(snapshot):
    """Escalate actionable evidence, leaving recovered incidents in the report."""
    activity = snapshot.get("activity", {})
    problems = []
    for job in snapshot["jobs"]:
        problems.extend(timer_issues(job, activity, snapshot["checked_at"]))
        unit = job["unit"]
        stats = activity.get(unit, {})
        service = job.get("systemd", {})
        # systemd reports a restarting daemon as activating or running, even
        # while it is repeatedly exiting. NRestarts alone can be months old.
        restarts = str(service.get("NRestarts") or "0")
        last = stats.get("last_failure_at")
        if (service.get("SubState") in {"auto-restart", "auto-restart-queued", "running"}
                and service.get("Restart") not in {None, "", "no"}
                and len(restarts) <= 10 and restarts.isdecimal() and int(restarts) >= 2
                and stats.get("failures", 0) >= 3 and last and 0 <= snapshot["checked_at"] - last <= GRACE):
            problems.append({"unit": unit, "problem": "recent_automatic_restarts",
                             "count": stats["failures"], "at": last,
                             "guidance": "Check the first failure and sustained progress after restart. "
                                         "Do not start a second instance."})
        if job.get("state") != "failed" or job.get("managed"):
            continue
        if not (job.get("shadow") or any(t.get("active") == "active" for t in job.get("timers", []))):
            continue
        if stats.get("failures", 0) >= 2:
            result = job.get("systemd", {}).get("Result", "")
            problems.append({"unit": unit, "problem": "repeated_service_failure",
                             "count": stats["failures"], "at": stats["last_failure_at"],
                             "guidance": RESULTS.get(result, RESULTS["other"])})
    return problems


def clean_restarts(jobs, now):
    """Match the latest successful deactivation and subsequent start for cycling daemons."""
    candidates = {job["unit"] for job in jobs
                  if job.get("systemd", {}).get("Restart") in ("always", "on-success")
                  and job["systemd"].get("SubState") == "running"
                  and job["systemd"].get("NRestarts") not in (None, "", "0")}
    if not candidates or len(candidates) > 128:
        return {}
    command = (
        "journalctl", "--system", "--no-pager", "--quiet", "--reverse", "--output=json",
        "--output-fields=MESSAGE_ID,UNIT,INVOCATION_ID,JOB_TYPE,JOB_RESULT", "--lines=1025",
        f"--since=@{now - DAY}", f"--until=@{now}", "_PID=1",
        f"MESSAGE_ID={UNIT_SUCCEEDED}", f"MESSAGE_ID={UNIT_FAILED}", f"MESSAGE_ID={UNIT_STARTED}",
        *(f"UNIT={name}" for name in sorted(candidates)),
    )
    pairs = {}
    try:
        records = subprocess.run(command, check=True, stdout=subprocess.PIPE,
                                 stderr=subprocess.DEVNULL, timeout=5).stdout
        for line in BytesIO(records):
            entry = json.loads(line)
            name = entry["UNIT"]
            if name not in candidates:
                continue
            pair = pairs.setdefault(name, [])
            if len(pair) < 2:
                pair.append(entry)
    except (OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError):
        return {}
    found = {}
    for name, pair in pairs.items():
        if len(pair) != 2:
            continue
        start, stop = pair
        if (start.get("MESSAGE_ID") != UNIT_STARTED or start.get("JOB_TYPE") != "start"
                or start.get("JOB_RESULT") != "done" or stop.get("MESSAGE_ID") != UNIT_SUCCEEDED):
            continue
        old, new = stop.get("INVOCATION_ID"), start.get("INVOCATION_ID")
        if old == new or not all(isinstance(v, str) and re.fullmatch("[a-f0-9]{32}", v) for v in (old, new)):
            continue
        try:
            ended = int(stop["__REALTIME_TIMESTAMP"]) // 1_000_000
            began = int(start["__REALTIME_TIMESTAMP"]) // 1_000_000
        except (KeyError, TypeError, ValueError):
            continue
        if now - DAY <= ended <= began <= now:
            found[name] = {"previous": old, "current": new, "ended_at": ended, "started_at": began}
    return found


def watch(snapshot, units, previous):
    """Compare process observations. A stable process alone cannot prove workload progress."""
    now = snapshot["checked_at"]
    jobs = {job["unit"]: job for job in snapshot["jobs"]}
    reports = {}
    for unit in units:
        row = jobs.get(unit, {}).get("systemd", {})
        stats = snapshot.get("activity", {}).get(unit, {})
        start = row.get("ExecMainStartTimestampMonotonic")
        restarts = row.get("NRestarts")
        old = previous.get(unit, {})
        if old.get("checked_at", 0) > now:
            raise ValueError("out-of-order daemon observation")
        active = row.get("ActiveState") == "active" and row.get("SubState") == "running"
        invocation = row.get("InvocationID")
        changed = bool(old and (old.get("start") != start or old.get("restarts") != restarts
                                or (old.get("invocation") and old["invocation"] != invocation)))
        recent = stats.get("last_failure_at")
        failed_between = bool(old and recent and recent > old["checked_at"])
        status = "missing" if not row else "inactive"
        if active:
            status = "observing"
            if changed or failed_between:
                status = "restarted"
                proof = snapshot.get("clean_restarts", {}).get(unit)
                prior_count = str(old.get("restarts"))
                if (proof and old.get("active") and not failed_between
                        and snapshot.get("journal", {}).get("coverage") == "sampled"
                        and old.get("invocation") == proof["previous"] and invocation == proof["current"]
                        and old["checked_at"] < proof["ended_at"] <= proof["started_at"] <= now
                        and prior_count.isdecimal() and len(prior_count) <= 10
                        and str(int(prior_count) + 1) == str(restarts)):
                    status = "clean_restart"
            elif (old.get("active") and start and start != "0"
                  and now - old.get("since", now) >= GRACE):
                status = "stable_process"
        since = old.get("since", now) if old.get("active") and active and not changed and not failed_between else now
        reports[unit] = {"checked_at": now, "active": active, "status": status, "since": since,
                         "start": start, "invocation": invocation, "restarts": restarts, "last_failure_at": recent,
                         "failure_count": stats.get("failures", 0), "workload_progress": "unverified"}
    return reports
