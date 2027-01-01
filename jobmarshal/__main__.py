"""Command line entry point."""

import argparse
import json
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

from . import __version__, coordination, inventory, planning, queue


def github(repository, workflow, limit):
    command = [
        "gh", "run", "list", "--repo", repository, "--limit", str(limit),
        "--json", "attempt,workflowDatabaseId,number,databaseId,event,headBranch,headSha,status,conclusion,createdAt,startedAt,url,workflowName",
    ]
    if workflow:
        command.extend(("--workflow", workflow))
    runs = json.loads(subprocess.check_output(command, text=True, timeout=30))
    return {
        "repository": repository,
        "sample_size": len(runs),
        "counts": dict(sorted(Counter(
            row["conclusion"] if row["status"] == "completed" else row["status"] for row in runs
        ).items())),
        "runs": runs, "advice": coordination.advise_ci(runs),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="version", version=__version__)
    parser.add_argument("--config", type=Path, default=Path("/etc/jobmarshal/config.json"))
    parser.add_argument("--state-dir", type=Path, default=Path("/var/lib/jobmarshal"))
    commands = parser.add_subparsers(dest="command", required=True)
    from . import advise, calendar_slots, fleet, incident, slots, scorecard, trail, trials
    for module in (advise, fleet, incident, trials):
        module.register(commands)
    from . import ci as fleet_ci
    fleet_ci.register(commands)
    coordination.register(commands)
    trail.register(commands)
    calendar_slots.register(commands)
    slots.register(commands)
    scorecard.register(commands)
    batch = commands.add_parser("batch-size", help="read the current bounded batch recommendation")
    batch.add_argument("unit")
    shadow = commands.add_parser("shadow", help="preview admission without queueing or starting anything")
    shadow.add_argument("--record", action="store_true", help="save aggregate observations")
    shadow.add_argument("--quiet", action="store_true")
    for name in ("request", "resolve", "pause", "resume"):
        command = commands.add_parser(name)
        command.add_argument("unit")
        if name == "resolve":
            command.add_argument("--expected-resolution")
    for name in ("report", "check", "inventory"):
        commands.add_parser(name)
    tick = commands.add_parser("tick")
    tick.add_argument("--quiet", action="store_true", help="suppress the queue snapshot on successful ticks")
    feedback = commands.add_parser("feedback", help="return recent queue decisions as structured JSON")
    feedback.add_argument("--limit", type=int, choices=range(1, 201), metavar="1..200", default=50)
    decisions = commands.add_parser("decisions", help="read a service's decision history in sequence order")
    decisions.add_argument("unit")
    decisions.add_argument("--after", type=int, default=0, help="exclusive sequence cursor")
    decisions.add_argument("--through", type=int, help="inclusive end sequence from the first page")
    decisions.add_argument("--limit", type=int, default=200, help="events per page, 1 to 1024")
    agent = commands.add_parser("agent-check", help="advise a read-only monitoring hook")
    agent.add_argument("--host", metavar="SSH_ALIAS")
    agent.add_argument("--expect", action="append", default=[], metavar="SCHEDULED_SERVICE")
    agent.add_argument("--watch", action="append", default=[], metavar="DAEMON.service")
    agent.add_argument("--history", type=Path, metavar="DIR", help="track rolling success on this operator machine")
    agent.add_argument("--health-report", type=Path, help="local JSON output from an external monitor")
    agent.add_argument("--require-health", action="append", default=[], metavar="UNIT/CHECK")
    agent.add_argument("--health-max-age", type=int, metavar="SECONDS", help="maximum report age (default 900)")
    agent.add_argument("--max-wait", type=int, default=3600, metavar="SECONDS")
    ci = commands.add_parser("github", help="read recent workflow runs with the operator's GitHub CLI")
    ci.add_argument("repository")
    ci.add_argument("--workflow")
    ci.add_argument("--limit", type=int, choices=range(1, 101), metavar="1..100", default=30)
    ci.add_argument("--runner-details", type=int, choices=range(1, 101), metavar="1..100",
                    help="sample job timings and repeated failed steps for the latest N runs")
    ci.add_argument("--failure-logs", type=int, choices=range(1, 101), metavar="1..100",
                    help="inspect up to N failed job logs for recurring test failures")
    ui = commands.add_parser("dashboard", help="open a private, live job dashboard")
    ui.add_argument("--host", action="append", default=[], metavar="SSH_ALIAS")
    ui.add_argument("--health-report", action="append", default=[], metavar="HOST=FILE")
    ui.add_argument("--require-health", action="append", default=[], metavar="HOST/UNIT/CHECK")
    ui.add_argument("--health-max-age", type=int, default=900, metavar="SECONDS")
    ui.add_argument("--manage", action="store_true", help="allow queue, pause and resume actions")
    ui.add_argument("--allow-unit", action="append", default=[], metavar="HOST/UNIT")
    ui.add_argument("--allow-action", action="append", choices=("request", "pause", "resume", "resolve"))
    ui.add_argument("--audit-dir", type=Path, default=Path.home() / ".local/state/jobmarshal")
    ui.add_argument("--github", metavar="OWNER/REPO", help="include recent Actions runs using local gh")
    ui.add_argument("--workflow", help="limit Actions runs to one workflow")
    ui.add_argument("--port", type=int, default=0, help="local loopback port (default: choose an unused port)")
    for command in (agent, ui):
        command.add_argument("--legacy-host", action="store_true", help="use the Jobharbour 0.3 remote CLI")
    args = parser.parse_args()
    if getattr(args, "legacy_host", False) and not args.host and not getattr(args, "replay", None):
        parser.error("--legacy-host requires --host")
    now = int(time.time())
    try:
        if hasattr(args, "coordination_handler"):
            return args.coordination_handler(args)
        if args.command == "agent-check":
            from .agent import assess, check_health
            from .remote import HOST_ALIAS, ssh

            if args.host is not None:
                if not HOST_ALIAS.fullmatch(args.host):
                    raise ValueError("use a simple SSH host alias")
                snapshot = ssh(args.host, "inventory", legacy=args.legacy_host)
            else:
                config = queue.policy(json.loads(args.config.read_text()))
                snapshot = inventory.collect(args.state_dir, config, now)
            advice = assess(snapshot, args.expect, args.max_wait, legacy=args.legacy_host)
            unknown = False
            if args.health_report or args.require_health or args.health_max_age is not None:
                unknown = check_health(advice, args.health_report, args.require_health,
                                       900 if args.health_max_age is None else args.health_max_age,
                                       {job["unit"] for job in snapshot["jobs"]})
            if args.watch:
                from .telemetry import watch
                if not args.history or not queue.unit_list(args.watch) or not all(
                        u.endswith(".service") for u in args.watch):
                    raise ValueError("watch requires a history directory and service names")
                with queue.locked(args.history, "daemons") as (path, data):
                    prior = data.setdefault(snapshot["host"], {})
                    reports = watch(snapshot, args.watch, prior)
                    prior.update(reports)
                    queue.save(path, data)
                advice["daemons"] = reports
                for unit, report in reports.items():
                    if report["status"] in {"missing", "inactive", "restarted"}:
                        advice["issues"].append({"unit": unit, "problem": "daemon_" + report["status"]})
            if args.history:
                from .history import observe
                def read_decisions(unit, after, through):
                    if args.host is not None:
                        return ssh(args.host, "decisions", unit, "--after", str(after), "--through", str(through),
                                   "--limit", "1024", legacy=args.legacy_host)
                    return queue.decisions(args.state_dir, unit, after, through, 1024)

                reader = read_decisions if snapshot.get("decision_log") == 1 else None
                advice["history"] = observe(args.history, snapshot, read_decisions=reader)
                for unit, report in advice["history"].items():
                    if report.get("error"):
                        advice["issues"].append({"unit": unit, "problem": "decision_history_unavailable"})
            print(json.dumps(advice, indent=2, sort_keys=True))
            return 2 if unknown else 1 if advice["issues"] else 0
        if args.command == "dashboard":
            from .dashboard import serve
            serve(args, github)
            return 0
        if args.command == "github":
            result = github(args.repository, args.workflow, args.limit)
            if args.runner_details or args.failure_logs:
                from . import ci_report
                result["runner_details"] = ci_report.inspect(
                    args.repository, result["runs"][:args.runner_details], failure_logs=args.failure_logs or 0)
        elif args.command == "decisions":
            result = queue.decisions(args.state_dir, args.unit, args.after, args.through, args.limit)
        elif args.command == "feedback":
            result = {"events": queue.feedback(args.state_dir, args.limit)}
        else:
            config = queue.policy(json.loads(args.config.read_text()))
            if args.command == "batch-size":
                config = trials.overlay(args.state_dir, config)
                with queue.locked(args.state_dir) as (_, rows):
                    print(planning.batch_size(rows.get(args.unit, {}), config["jobs"][args.unit]))
                return 0
            if args.command == "shadow":
                result = inventory.preview(args.state_dir, config, now, args.record)
                if args.quiet:
                    return 0
            elif args.command == "check":
                result = {"valid": True, "managed": sorted(config["jobs"])}
            elif args.command in {"request", "resolve"}:
                result = queue.request(args.state_dir, config["jobs"], args.unit, None,
                                       resolve=args.command == "resolve",
                                       expected_resolution=getattr(args, "expected_resolution", None))
            elif args.command in {"pause", "resume"}:
                result = queue.set_paused(args.state_dir, config["jobs"], args.unit, args.command == "pause")
            elif args.command == "inventory":
                result = inventory.collect(args.state_dir, config, now)
            elif args.command == "tick":
                result = queue.tick(args.state_dir, config, None)
            else:
                result = queue.report(args.state_dir, config, now)
        if args.command != "tick" or not args.quiet:
            print(json.dumps(result, indent=2, sort_keys=True))
    except (OSError, ValueError, TypeError, KeyError, AttributeError, subprocess.SubprocessError) as error:
        if args.command == "agent-check":
            print(json.dumps({"error": "inventory or assessment unavailable", "issues": None}))
            return 2
        print(f"jobmarshal: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
