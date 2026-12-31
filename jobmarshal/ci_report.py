"""Read-only runner timing and repeated failure analysis for one GitHub workflow."""

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
import re
import subprocess


def elapsed(start, end):
    if not start or not end:
        return None
    try:
        seconds = (datetime.fromisoformat(end.replace("Z", "+00:00"))
                   - datetime.fromisoformat(start.replace("Z", "+00:00"))).total_seconds()
    except (ValueError, TypeError, AttributeError):
        return None
    return int(seconds) if seconds >= 0 else None


def summarise(jobs):
    runners = defaultdict(list)
    failures = defaultdict(set)
    for job in jobs:
        runners[job.get("runner_name") or "unassigned"].append(job)
        if job.get("conclusion") == "failure":
            for step in job.get("steps") or []:
                if step.get("conclusion") == "failure":
                    failures[job["name"], step["name"]].add(job["run_id"])
    groups = []
    for runner, items in sorted(runners.items()):
        group = {"runner": runner, "jobs": len(items)}
        for outcome in ("success", "failure", "cancelled", "timed_out"):
            group[outcome] = sum(j.get("conclusion") == outcome for j in items)
        for key, start, end in (("wait", "created_at", "started_at"), ("execution", "started_at", "completed_at")):
            times = sorted(n for j in items if j.get("runner_name")
                           and (n := elapsed(j.get(start), j.get(end))) is not None)
            group[key] = {"samples": len(times), "p95_seconds": times[(95 * len(times) - 1) // 100] if times else None}
        groups.append(group)
    return {"runners": groups, "repeated_steps": [
        {"job": job, "step": step, "runs": sorted(ids)}
        for (job, step), ids in sorted(failures.items()) if len(ids) > 1]}


def inspect(repository, runs):
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+", repository):
        raise ValueError("use OWNER/REPO")

    def read(run):
        run_id = int(run["databaseId"])
        try:
            page = json.loads(subprocess.check_output(
                ["gh", "api", f"repos/{repository}/actions/runs/{run_id}/jobs?per_page=100"],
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
    return {**summarise([job for jobs, _ in pages for job in jobs]),
            "runs_without_jobs": empty,
            "sampled_runs": len(pages), "partial_runs": sum(partial for _, partial in pages)}
