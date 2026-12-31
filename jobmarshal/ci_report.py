"""Read-only runner timing and repeated failure analysis for recent GitHub workflow runs."""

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
                   "message": "The same step fails in several commits. Fix the shared cause once."}
                  for row in repeated if row["commits"] > 1)
    return advice


def summarise(jobs):
    runners = defaultdict(list)
    failures = defaultdict(set)
    commits = defaultdict(set)
    for job in jobs:
        runners[job.get("runner_name") or "unassigned"].append(job)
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


def inspect(repository, runs):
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
    return {**summarise([job for jobs, _ in pages for job in jobs]),
            "runs_without_jobs": empty,
            "sampled_runs": len(pages), "partial_runs": sum(partial for _, partial in pages)}
