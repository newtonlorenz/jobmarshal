"""Read-only runner timing and repeated failure analysis for recent GitHub workflow runs."""

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from functools import lru_cache
import hashlib
import json
import os
import re
import selectors
import subprocess
import time


def elapsed(start, end):
    if not start or not end:
        return None
    try:
        seconds = (datetime.fromisoformat(end.replace("Z", "+00:00"))
                   - datetime.fromisoformat(start.replace("Z", "+00:00"))).total_seconds()
    except (ValueError, TypeError, AttributeError):
        return None
    return int(seconds) if seconds >= 0 else None


def seconds(value):
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except (ValueError, TypeError, AttributeError):
        return None


def busy_time(jobs):
    """Union of execution intervals, so overlapping records never exceed the elapsed window."""
    spans = sorted((start, end) for j in jobs if (start := seconds(j.get("started_at"))) is not None
                   and (end := seconds(j.get("completed_at"))) is not None and end >= start)
    busy, reached = 0, None
    for start, end in spans:
        if reached is None or start > reached:
            busy += end - start
        elif end > reached:
            busy += end - reached
        reached = end if reached is None else max(reached, end)
    return int(busy), int(reached - spans[0][0]) if spans else 0


def flaky(jobs):
    """The same job on the same commit both failed and passed."""
    seen = defaultdict(lambda: defaultdict(set))
    for job in jobs:
        if job.get("head_sha") and job.get("conclusion") in {"success", "failure"}:
            seen[job.get("workflow_name"), job["name"], job["head_sha"]][job["conclusion"]].add(job["run_id"])
    names = defaultdict(int)
    for (workflow, name, _), outcomes in seen.items():
        names[workflow or "", name] += len(outcomes) == 2
    return [{"workflow": workflow, "job": name, "commits": count}
            for (workflow, name), count in sorted(names.items()) if count]


def advise(groups, repeated, unstable):
    advice = []
    for group in groups:
        if group["runner"] == "unassigned":
            continue
        wait = group["wait"]["p95_seconds"] or 0
        if wait > 600 and (group["utilisation"] or 0) >= 0.8:
            advice.append({"kind": "runner_saturated", "runner": group["runner"],
                           "message": "Jobs queue behind a busy runner. Shorten the job or add capacity."})
        elif wait > 600:
            advice.append({"kind": "runner_idle_while_waiting", "runner": group["runner"],
                           "message": "Jobs waited while this runner had free time. Check labels and concurrency groups."})
        if group["busy_seconds"] and group["discarded_seconds"] * 5 >= group["busy_seconds"]:
            advice.append({"kind": "discarded_work", "runner": group["runner"],
                           "message": "At least a fifth of runner time went to cancelled jobs. Batch pushes or start later."})
    advice.extend({"kind": "unstable_job", "workflow": row["workflow"], "job": row["job"],
                   "message": "Passed and failed on the same commit. Isolate the test before retrying it."} for row in unstable)
    advice.extend({"kind": "recurring_failure", "workflow": row["workflow"], "job": row["job"], "step": row["step"],
                   "message": "Several commits failed in this step. Compare failing tests before assuming a common cause."}
                  for row in repeated if row["commits"] > 1)
    return advice


def summarise(jobs, *, current_failures=None):
    runners = defaultdict(list)
    failures = defaultdict(set)
    commits = defaultdict(set)
    for job in jobs:
        runners[job.get("runner_name") or "unassigned"].append(job)
    for job in (jobs if current_failures is None else current_failures):
        if job.get("conclusion") == "failure":
            for step in job.get("steps") or []:
                if step.get("conclusion") == "failure":
                    failures[job.get("workflow_name") or "", job["name"], step["name"]].add(job["run_id"])
                    commits[job.get("workflow_name") or "", job["name"], step["name"]].add(job.get("head_sha"))
    groups = []
    for runner, items in sorted(runners.items()):
        group = {"runner": runner, "jobs": len(items)}
        for outcome in ("success", "failure", "cancelled", "timed_out"):
            group[outcome] = sum(j.get("conclusion") == outcome for j in items)
        for key, start, end in (("wait", "created_at", "started_at"), ("execution", "started_at", "completed_at")):
            times = sorted(n for j in items if j.get("runner_name")
                           and (n := elapsed(j.get(start), j.get(end))) is not None)
            group[key] = {"samples": len(times), "p95_seconds": times[(95 * len(times) - 1) // 100] if times else None}
        group["busy_seconds"], window = busy_time(items)
        group["utilisation"] = round(group["busy_seconds"] / window, 3) if window else None
        group["discarded_seconds"] = sum(elapsed(j.get("started_at"), j.get("completed_at")) or 0
                                         for j in items if j.get("conclusion") == "cancelled")
        groups.append(group)
    repeated = [{"workflow": workflow, "job": job, "step": step, "runs": sorted(ids),
                 "commits": len(commits[workflow, job, step] - {None})}
                for (workflow, job, step), ids in sorted(failures.items()) if len(ids) > 1]
    unstable = flaky(jobs)
    return {"runners": groups, "repeated_steps": repeated, "unstable_jobs": unstable,
            "advice": advise(groups, repeated, unstable)}


# Job logs are opt-in. Read the API response directly, never a saved archive
# or shell pipeline. Bound both the bytes retained and the read deadline.
LOG_LIMIT = 2 * 1024 * 1024
MAX_SIGNATURES = 100


@lru_cache(maxsize=1)
def log_flags():
    # Recent gh versions reject even piped responses containing ANSI colour.
    # This stream goes only to our parser. Never copy it to a terminal.
    help_text = subprocess.run(["gh", "api", "--help"], stdout=subprocess.PIPE,
                               stderr=subprocess.DEVNULL, timeout=5).stdout
    return ("--allow-escape-sequences",) if b"--allow-escape-sequences" in help_text else ()


def read_log(repository, job_id):
    command = ["gh", "api", *log_flags(), f"repos/{repository}/actions/jobs/{int(job_id)}/logs"]
    deadline = time.monotonic() + 15
    with selectors.DefaultSelector() as selector, subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as process:
        data = bytearray()
        try:
            selector.register(process.stdout, selectors.EVENT_READ)
            while len(data) <= LOG_LIMIT:
                wait = deadline - time.monotonic()
                if wait <= 0 or not selector.select(wait):
                    raise subprocess.TimeoutExpired(command, 15)
                chunk = os.read(process.stdout.fileno(), min(65536, LOG_LIMIT + 1 - len(data)))
                if not chunk:
                    if process.wait(timeout=max(0, deadline - time.monotonic())):
                        raise OSError("job log unavailable")
                    break
                data.extend(chunk)
        finally:
            if process.poll() is None:
                process.kill()
        return bytes(data)


COLOUR = re.compile(rb"\x1b\[[0-9;:]*m")
STAMP = re.compile(r"^\d{4}-\d\d-\d\dT[\d:.]+Z\s+")
UNITTEST = re.compile(r"^(?:FAIL|ERROR): (test\w*) \(([\w.]{1,240})\)")
PYTEST = re.compile(r"^(?:FAILED|ERROR) ([\w./-]{1,240}\.py(?:::\w+){1,6})(?:\[.*\])? - (.+)")
EXCEPTION = re.compile(r"^([\w.]{0,80}(?:Error|Exception)|SystemExit)(?::|$)")


def signatures(data):
    """Recognise Python test identifiers. Never emit tracebacks, parameters or messages."""
    pending = None
    found = set()
    for raw in data.splitlines():
        line = STAMP.sub("", COLOUR.sub(b"", raw[:4096]).decode("utf-8", "replace")).strip()
        match = UNITTEST.match(line)
        if match:
            name, path = match.groups()
            pending = path if path.endswith("." + name) else path + "." + name
            continue
        match = PYTEST.match(line)
        if match:
            pending, line = match.groups()
            if pending.startswith(("/", "../")):
                pending = pending.rsplit("/", 1)[-1]
        if not pending:
            continue
        error = EXCEPTION.match(line)
        if not error and not match:
            continue
        # Volatile numbers, paths and quoted values should not split one
        # failure into a different group for each worker or timestamp.
        normal = re.sub(r"""'[^']*'|"[^"]*"|(?:https?://|/)[^\s]+|0x[\da-fA-F]+|\d+""", "#", line)
        digest = hashlib.sha256(" ".join(normal.split()).encode()).hexdigest()[:16]
        found.add((pending, error[1] if error else "failure", digest))
        pending = None
        if len(found) >= MAX_SIGNATURES:
            break
    return found


def diagnose(repository, jobs, budget):
    eligible = [job for job in jobs if job.get("conclusion") == "failure"]
    stats = dict(eligible=len(eligible), sampled=0, unavailable=0, truncated=0, unrecognised=0)
    groups = defaultdict(set)
    for job in eligible[:budget]:
        try:
            data = read_log(repository, job["id"])
        except (KeyError, OSError, subprocess.SubprocessError, ValueError, TypeError):
            stats["unavailable"] += 1
            continue
        stats["sampled"] += 1
        if len(data) > LOG_LIMIT:
            stats["truncated"] += 1
            data = data[:LOG_LIMIT].rpartition(b"\n")[0]
        failures = signatures(data)
        if not failures:
            stats["unrecognised"] += 1
        for test, error, digest in failures:
            groups[job.get("workflow_name") or "", job["name"], test, error, digest].add(
                (job["run_id"], job.get("run_attempt") or 1))
    rows = [{"workflow": flow, "job": name, "test": test, "error": error, "fingerprint": digest,
             "attempts": [{"run_id": run, "attempt": attempt} for run, attempt in sorted(attempts)]}
            for (flow, name, test, error, digest), attempts in sorted(groups.items())]
    return {"failure_logs": stats, "test_failures": sorted(rows, key=lambda x: -len(x["attempts"]))}


def inspect(repository, runs, *, failure_logs=0):
    if type(failure_logs) is not int or not 0 <= failure_logs <= 100:
        raise ValueError("sample at most 100 logs")
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+", repository):
        raise ValueError("use OWNER/REPO")

    def read(run):
        run_id = int(run["databaseId"])
        try:
            page = json.loads(subprocess.check_output(
                ["gh", "api", f"repos/{repository}/actions/runs/{run_id}/jobs?per_page=100&filter=all"],
                timeout=15, stderr=subprocess.DEVNULL))
            return page["jobs"], page["total_count"] > len(page["jobs"])
        except (OSError, KeyError, ValueError, subprocess.SubprocessError):
            return [], True

    runs = list(runs)
    with ThreadPoolExecutor(max_workers=3) as pool:
        pages = list(pool.map(read, runs))
    # A complete empty page can precede assignment or follow cancellation.
    # A failed lookup provides no such evidence.
    empty = [{"run_id": int(run["databaseId"]), "status": run.get("status"),
              "conclusion": run.get("conclusion")}
             for run, (jobs, partial) in zip(runs, pages) if not jobs and not partial]
    # filter=all includes previous attempts. Count their runner time but
    # distinguish their failures from current, actionable failures.
    earlier, current = [], []
    for run, (jobs, _) in zip(runs, pages):
        for job in jobs:
            if job.get("conclusion") != "failure" or run.get("conclusion") == "cancelled":
                continue
            attempt = job.get("run_attempt") or 1
            if attempt < (run.get("attempt") or 1):
                earlier.append({"run_id": job["run_id"], "attempt": attempt, "job": job["name"]})
            else:
                current.append(job)
    details = diagnose(repository, current, failure_logs) if failure_logs else {}
    return {**summarise([job for jobs, _ in pages for job in jobs], current_failures=current),
            **details, "earlier_failed_attempts": earlier,
            "runs_without_jobs": empty,
            "sampled_runs": len(pages), "partial_runs": sum(partial for _, partial in pages)}
