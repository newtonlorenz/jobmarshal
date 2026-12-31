"""One evidence bundle per troubled service, with the next safe step."""

import json
import time

from . import agent, evidence, planning, queue, trail, trials

TROUBLE = {"failed", "uncertain"}


def remedies(unit, job, row, now, max_wait=3600):
    code, guidance = agent.action(row, now, max_wait)
    steps = [{"action": code, "guidance": guidance}]
    state = row.get("state")
    if state in TROUBLE:
        steps.append({"action": "read_journal", "guidance": "Read this attempt's own output first.",
                      "command": ["journalctl", "-u", unit, "--since", f"@{row.get('started_at', row['requested_at'])}"]})
    if job is None:
        steps.append({"action": "restore_policy", "guidance": "The service left the policy with work outstanding."})
        return steps
    if state == "uncertain":
        if job["supersede_uncertain"]:
            steps.append({"action": "await_next_request",
                          "guidance": "This job is safe to repeat. Its next scheduled request replaces the attempt."})
        elif job["replay_safe"]:
            steps.append({"action": "resolve_after_inspection", "guidance": "Resolve only this inspected attempt.",
                          "command": ["jobmarshal", "resolve", unit, "--expected-resolution", row.get("resolution_id")]})
        else:
            steps.append({"action": "reconcile_externally",
                          "guidance": "Check the provider's records. Never resolve on the exit status alone."})
    elif state == "failed" and row.get("cooldown_until", 0) > now:
        steps.append({"action": "respect_cooldown", "guidance": "New requests wait until the cooldown ends.",
                      "until": row["cooldown_until"]})
    return steps


def build(directory, config, unit, now):
    with queue.locked(directory) as (_, state):
        row = state.get(unit)
    if row is None:
        raise ValueError(f"no queue record for {unit}")
    runs = row.get("recent_runs", [])
    streak = []
    for run in reversed(runs):
        if run["state"] not in TROUBLE:
            break
        streak.append(run)
    healthy = [r for r in runs if r["state"] == "succeeded"]
    since = streak[-1]["requested_at"] if streak else row.get("requested_at", 0)
    trouble = (row.get("state") in TROUBLE
               or planning.overdue(config["jobs"].get(unit, queue.JOB_DEFAULTS), row, now))
    try:
        transitions = trail.search(directory, unit, since=since, limit=20)
        history = {"gap": transitions["gap"], "events": transitions["events"]}
    except (OSError, ValueError):
        history = {"gap": True, "events": []}
    changes = [t for t in [*trials.read(directory).get("history", []), *trials.read(directory).get("current", {}).values()]
               if isinstance(t, dict) and t.get("unit") == unit]
    return {
        "unit": unit, "checked_at": now, "open": bool(trouble), "state": row.get("state"),
        "reason": row.get("reason"), "classification": row.get("last_run", {}).get("classification"),
        "started_at": since if trouble else None, "failed_in_a_row": len(streak),
        "last_success_at": healthy[-1]["finished_at"] if healthy else None,
        "usual": evidence.summary(healthy), "recent": evidence.summary(runs[-10:]),
        "policy_trials": changes[-3:], "history": history,
        "next_steps": remedies(unit, config["jobs"].get(unit), row, now),
    }


def _cli(args):
    config = trials.overlay(args.state_dir, queue.policy(json.loads(args.config.read_text())))
    print(json.dumps(build(args.state_dir, config, args.unit, int(time.time())), indent=2, sort_keys=True))
    return 0


def register(commands):
    command = commands.add_parser("incident", help="collect the evidence and safe next steps for one service")
    command.add_argument("unit")
    command.set_defaults(coordination_handler=_cli)
