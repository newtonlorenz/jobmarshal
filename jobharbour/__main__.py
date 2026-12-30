"""Command line entry point."""

import argparse
import json
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

from . import inventory, queue


def github(repository, workflow, limit):
    command = [
        "gh", "run", "list", "--repo", repository, "--limit", str(limit),
        "--json", "databaseId,event,headBranch,headSha,status,conclusion,createdAt,startedAt,url,workflowName",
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
        "runs": runs,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path("/etc/jobharbour/config.json"))
    parser.add_argument("--state-dir", type=Path, default=Path("/var/lib/jobharbour"))
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("request", "resolve", "pause", "resume"):
        command = commands.add_parser(name)
        command.add_argument("unit")
    for name in ("report", "check", "inventory"):
        commands.add_parser(name)
    tick = commands.add_parser("tick")
    tick.add_argument("--quiet", action="store_true", help="suppress the queue snapshot on successful ticks")
    feedback = commands.add_parser("feedback", help="return recent queue decisions as structured JSON")
    feedback.add_argument("--limit", type=int, choices=range(1, 201), metavar="1..200", default=50)
    ci = commands.add_parser("github", help="read recent workflow runs with the operator's GitHub CLI")
    ci.add_argument("repository")
    ci.add_argument("--workflow")
    ci.add_argument("--limit", type=int, choices=range(1, 101), metavar="1..100", default=30)
    ui = commands.add_parser("dashboard", help="open a private, live job dashboard")
    ui.add_argument("--host", action="append", default=[], metavar="SSH_ALIAS")
    ui.add_argument("--manage", action="store_true", help="allow queue, pause and resume actions")
    ui.add_argument("--github", metavar="OWNER/REPO", help="include recent Actions runs using local gh")
    ui.add_argument("--workflow", help="limit Actions runs to one workflow")
    ui.add_argument("--port", type=int, default=0, help="local loopback port (default: choose an unused port)")
    args = parser.parse_args()
    now = int(time.time())
    try:
        if args.command == "dashboard":
            from .dashboard import serve
            serve(args, github)
            return 0
        if args.command == "github":
            result = github(args.repository, args.workflow, args.limit)
        elif args.command == "feedback":
            result = {"events": queue.feedback(args.state_dir, args.limit)}
        else:
            config = queue.policy(json.loads(args.config.read_text()))
            if args.command == "check":
                result = {"valid": True, "managed": sorted(config["jobs"])}
            elif args.command in {"request", "resolve"}:
                result = queue.request(args.state_dir, config["jobs"], args.unit, now,
                                       resolve=args.command == "resolve")
            elif args.command in {"pause", "resume"}:
                result = queue.set_paused(args.state_dir, config["jobs"], args.unit, args.command == "pause", now)
            elif args.command == "inventory":
                result = inventory.collect(args.state_dir, config, now)
            elif args.command == "tick":
                result = queue.tick(args.state_dir, config, now)
            else:
                result = queue.report(args.state_dir, config, now)
        if args.command != "tick" or not args.quiet:
            print(json.dumps(result, indent=2, sort_keys=True))
    except (OSError, ValueError, TypeError, KeyError, AttributeError, subprocess.SubprocessError) as error:
        print(f"jobharbour: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
