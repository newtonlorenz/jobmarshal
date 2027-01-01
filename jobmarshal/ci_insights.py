"""Combine existing GitHub summaries and task receipts without reading job logs."""

from collections import Counter, defaultdict
import math
import re

from .evidence import percentile


LIMIT = 50
LOG_COUNTS = ("eligible", "sampled", "unavailable", "truncated", "unrecognised")


def measure(value):
    if type(value) not in (int, float) or not 0 <= value <= 10**12:
        raise ValueError("invalid task measurement")
    return value


def count(value):
    if type(value) is not int or not 0 <= value <= 10**12:
        raise ValueError("invalid report count")
    return value


def identifier(value, pattern=r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}"):
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise ValueError("invalid CI identifier")
    return value


def runner_summary(repository, row):
    """Report each runner separately. Percentiles from separate reports cannot be pooled."""
    name = identifier(row["runner"], r"[^\x00-\x1f\x7f]{1,256}")
    result = {"repository": repository, "runner": name, "jobs": count(row["jobs"]),
              "discarded_seconds": count(row["discarded_seconds"]), "dominant_stage": "unknown"}
    for stage, key in (("queue", "wait"), ("execution", "execution")):
        n = count(row[key]["samples"])
        result[stage + "_samples"] = n
        result[stage + "_p95_seconds"] = count(row[key]["p95_seconds"]) if n else None
    if min(result["queue_samples"], result["execution_samples"]) >= 5:
        wait, work = result["queue_p95_seconds"], result["execution_p95_seconds"]
        result["dominant_stage"] = "queue" if wait > work else "execution" if work > wait else "equal"
    return result


def signatures(repository, details, runs, failures):
    for group in details.get("test_failures", []):
        key = (identifier(group["test"], r"[\w./:-]{1,4096}"), identifier(group["error"], r"[\w.]{1,100}"),
               identifier(group["fingerprint"], r"[a-f0-9]{16}"))
        for occurrence in group["attempts"]:
            run_id = count(occurrence["run_id"])
            run = runs.get(run_id)
            if (not run or run.get("conclusion") != "failure" or
                    count(occurrence["attempt"]) != (run.get("attempt") or 1)):
                continue
            # Repeated jobs in a matrix are one affected run. A branch is local to a repository.
            failures[key][repository, run_id] = run.get("headBranch")


def recurring(failures):
    for (test, error, digest), runs in failures.items():
        if len(runs) < 2:
            continue
        repositories = sorted({repo for repo, _ in runs})
        branches = {(repo, branch) for (repo, _), branch in runs.items() if branch}
        yield {"test": test, "error": error, "fingerprint": digest, "runs": len(runs),
               "repositories": repositories, "branches": len(branches)}


def repository_summary(repository, report, runners, failures):
    if report.get("repository", repository) != repository:
        raise ValueError("repository and report disagree")
    runs = {count(row["databaseId"]): row for row in report["runs"]}
    if len(runs) != len(report["runs"]):
        raise ValueError("use a single current row per workflow run")
    outcomes = Counter(run.get("conclusion") for run in runs.values())
    possible = {item["id"] for item in report.get("advice", [])
                if item["action"] == "check_supersession" and item["id"] in runs}
    details = report.get("runner_details")
    result = {"repository": repository, "runs": len(runs), "failed": outcomes["failure"],
              "cancelled": outcomes["cancelled"], "possible_supersessions": len(possible),
              "sampled_runs": None, "partial_runs": None, "earlier_failed_attempts": None,
              "failure_logs": None}
    if details is None:
        return result
    prior = {(count(item["run_id"]), count(item["attempt"])) for item in details["earlier_failed_attempts"]}
    result.update(sampled_runs=count(details["sampled_runs"]), partial_runs=count(details["partial_runs"]),
                  earlier_failed_attempts=len(prior))
    if "failure_logs" in details:
        result["failure_logs"] = {key: count(details["failure_logs"][key]) for key in LOG_COUNTS}
    runners.extend(runner_summary(repository, row) for row in details["runners"])
    signatures(repository, details, runs, failures)
    return result


def task_profiles(history):
    tasks = defaultdict(list)
    for row in history:
        if row["status"] not in ("passed", "failed", "error"):
            raise ValueError("invalid task status")
        tasks[identifier(row["id"])].append(row)
    for name, rows in tasks.items():
        outcomes = Counter(row["status"] for row in rows)
        passed = [row for row in rows if row["status"] == "passed"]
        durations = [measure(row["seconds"]) for row in passed]
        memory = [measure(row["memory_mib"]) for row in passed if row.get("memory_mib") is not None]
        cpu = [row for row in passed if row.get("cpu_seconds") is not None and row["seconds"] > 0]
        cores = sum(measure(row["cpu_seconds"]) for row in cpu) / sum(row["seconds"] for row in cpu) if cpu else None
        if cores is not None and not math.isfinite(cores):
            raise ValueError("invalid CPU measurement")
        median, tail, peak = percentile(durations, 50), percentile(durations), max(memory, default=None)
        flags = []
        if len(passed) >= 5 and tail >= max(median * 2, median + 1):
            flags.append("variable")
        if tail is not None and tail >= 60:
            flags.append("slow")
        if peak is not None and peak >= 1024:
            flags.append("memory_heavy")
        yield {"id": name, "passed": len(passed), "failed": outcomes["failed"], "errors": outcomes["error"],
               "p50_seconds": median, "p95_seconds": tail, "peak_memory_mib": peak,
               "memory_samples": len(memory), "cpu_samples": len(cpu),
               "mean_cpu_cores": round(cores, 3) if cpu else None, "flags": flags}


def analyse(reports, history=()):
    """Summarise the supplied samples only. All omitted row counts are explicit."""
    if not isinstance(reports, dict) or len(reports) > 100 or not isinstance(history, (tuple, list)):
        raise ValueError("supply up to 100 repository reports and a list of task receipts")
    runners = []
    failures = defaultdict(dict)
    try:
        repositories = [repository_summary(identifier(repo, r"[\w.-]{1,100}/[\w.-]{1,100}"),
                                           reports[repo], runners, failures) for repo in sorted(reports)]
        if len({r["repository"].lower() for r in repositories}) != len(repositories):
            raise ValueError("use one report per repository")
        repeated = sorted(recurring(failures), key=lambda r: (-r["runs"], r["test"], r["fingerprint"]))
        profiles = sorted(task_profiles(history), key=lambda r: (-(r["p95_seconds"] or 0), r["id"]))
    except (KeyError, AttributeError, TypeError) as exc:
        raise ValueError("invalid GitHub report or task receipt") from exc
    runners.sort(key=lambda r: (-(r["queue_p95_seconds"] or 0), r["repository"], r["runner"]))
    totals = {key: sum(row[key] or 0 for row in repositories)
              for key in ("runs", "failed", "cancelled", "possible_supersessions", "earlier_failed_attempts")}
    if any(row["earlier_failed_attempts"] is None for row in repositories):
        totals["earlier_failed_attempts"] = None
    totals.update(repositories=len(repositories), task_attempts=len(history))
    result = {"totals": totals, "repositories": repositories, "omitted": {}}
    for key, rows in (("runners", runners), ("recurring_failures", repeated), ("tasks", profiles)):
        result[key] = rows[:LIMIT]
        result["omitted"][key] = len(rows) - len(result[key])
    return result
