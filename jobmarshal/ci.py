"""Portable CI. The coordinator leases names, workers own their commands."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import select
from pathlib import Path
import secrets
import subprocess
import sys
import time

from . import ci_insights, ci_plan, ci_run
from .remote import HOST_ALIAS

DEFAULT_DIR = Path.home() / ".local/state/jobmarshal/ci"
POLICY = ("objective", "max_memory_full_avg60", "max_io_full_avg60", "max_cpu_some_avg60")
MAX_REQUEST = 16384


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def manifest(path):
    data = read(path)
    if not isinstance(data, dict) or set(data) - {"tasks", "revision", *POLICY}:
        raise ValueError("invalid CI manifest")
    ci_insights.identifier(data["revision"])
    if not isinstance(data["tasks"], list) or not data["tasks"]:
        raise ValueError("a non-empty task list is required")
    tasks = {}
    for task in data["tasks"]:
        if not isinstance(task, dict) or set(task) - {
                "id", "argv", "seconds", "memory_mib", "labels", "priority", "replay_safe", "timeout_seconds"}:
            raise ValueError("unknown task field")
        name = ci_insights.identifier(task["id"])
        args = task.get("argv")
        timeout = task.get("timeout_seconds", 600)
        if (name in tasks or not isinstance(args, list) or not args or not args[0]
                or not all(isinstance(s, str) and "\x00" not in s for s in args)
                or type(timeout) not in (int, float) or not .001 <= timeout <= 86400):
            raise ValueError("invalid task command, timeout or duplicate ID")
        tasks[name] = task
    checksum = hashlib.sha256(json.dumps(data, sort_keys=True, allow_nan=False).encode()).hexdigest()
    return data, tasks, checksum


def history(paths):
    rows = []
    for path in paths:
        sample = read(path)
        if isinstance(sample, dict):
            sample = sample["results"]
        if not isinstance(sample, list):
            raise ValueError("expected an array of previous results")
        rows.extend(sample)
    return rows


def make_plan(args):
    data, tasks, checksum = manifest(args.manifest)
    spec = {key: data[key] for key in POLICY if key in data}
    spec["tasks"] = [{k: v for k, v in task.items() if k not in ("argv", "timeout_seconds")}
                     for task in tasks.values()]
    runners = []
    for path in args.snapshots:
        report = read(path)
        runners.extend(report if isinstance(report, list) else [report])
    spec.update(runners=runners, history=history(args.history))
    plan = ci_plan.plan(spec)
    return plan, checksum


def snapshot(args):
    return ci_run.snapshot(args.runner, slots=args.slots, labels=args.label,
                           reserve_mib=args.reserve_mib, speed=args.speed, cost_per_hour=args.cost_per_hour)


def ssh(alias, command, payload=None):
    if not HOST_ALIAS.fullmatch(alias):
        raise ValueError("expected an SSH alias")
    call = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "--", alias,
            "/usr/local/bin/jobmarshal", "ci", *command]
    response = subprocess.run(call, input=payload or b"", timeout=10, check=True, stdout=subprocess.PIPE)
    return json.loads(response.stdout)


def discover(aliases, slots=1):
    # Cost and labels are local policy. Remote discovery returns the unmodified host sample.
    if not 1 <= slots <= 1024 or not 1 <= len(aliases) <= 64:
        raise ValueError("use 1 to 64 hosts with 1 to 1024 slots per host")

    def sample(host):
        try:
            row = ssh(host, ["snapshot", "--runner", host, "--slots", str(slots)])
            if row["id"] != host:
                raise ValueError("runner identity mismatch")
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
            row = {"id": host, "online": False, "checked_at": 0, "available_mib": 0, "slots": 1}
        return row

    with ThreadPoolExecutor(max_workers=16) as pool:
        return list(pool.map(sample, aliases))


def coordinate(directory, request):
    from . import ci_leases
    return ci_leases.handle(directory, request)


def rpc(directory, request):
    if request["action"] not in ("claim", "heartbeat", "finish", "decline", "status"):
        raise ValueError("CI runs must be initialised on the coordinator")
    return coordinate(directory, request)


def stdio(request):
    # Heartbeats can time out on another thread. Never leave a daemon
    # blocked on the interpreter's buffered streams during shutdown.
    payload = (json.dumps(request) + "\n").encode()
    if len(payload) > MAX_REQUEST or os.write(1, payload) != len(payload):
        raise ValueError("invalid or incomplete worker request")
    data = bytearray()
    until = time.monotonic() + 10
    while len(data) < MAX_REQUEST:
        if not select.select([0], [], [], max(0, until - time.monotonic()))[0]:
            raise ValueError("coordinator timeout")
        chunk = os.read(0, MAX_REQUEST - len(data))
        if not chunk:
            break
        data.extend(chunk)
        if data.endswith(b"\n"):
            return json.loads(data)
    raise ValueError("missing or oversized coordinator response")


def exchange(args, request):
    if args.coordinator:
        return ssh(args.coordinator, ["rpc"], json.dumps(request).encode())
    if args.stdio:
        return stdio(request)
    return rpc(args.state, request)


def fits(args, data, task, assignment, sample):
    if (args.slot >= sample["slots"] or sample["available_mib"] is None
            or sample["available_mib"] < max(args.reserve_mib, assignment["reserve_mib"]) + assignment["memory_mib"]
            or not set(task.get("labels", ())).issubset(sample["labels"])):
        return False
    for name in POLICY[1:]:
        threshold = data.get(name)
        if threshold is not None:
            current = sample.get(name[4:])
            if current is None or not 0 <= current <= threshold:
                return False
    return True


def worker(args):
    data, tasks, checksum = manifest(args.manifest)
    session = {"run": args.run, "manifest": checksum, "runner": args.runner,
               "slot": args.slot, "worker": secrets.token_hex(16)}
    end = time.monotonic() + args.wait
    while True:
        lease = exchange(args, dict(session, action="claim"))
        if lease["status"] == "done":
            return
        if lease["status"] == "idle":
            if time.monotonic() >= end:
                raise ValueError("worker wait expired; inspect coordinator status")
            time.sleep(1)
            continue
        if lease["status"] != "leased":
            raise ValueError("unexpected claim response")
        task = tasks[lease["id"]]
        identity = dict(session, id=task["id"], token=lease["token"])

        sample = snapshot(args)
        declined = False

        def heartbeat():
            nonlocal declined
            headroom = sample["available_mib"] - max(args.reserve_mib, lease["reserve_mib"])
            reply = exchange(args, dict(identity, action="heartbeat", headroom_mib=headroom))
            declined = reply["status"] == "declined"
            return reply["status"] == "ok"

        interval = lease["lease_seconds"] / 3
        if fits(args, data, task, lease, sample):
            result = ci_run.execute(task, args.runner, heartbeat=heartbeat, interval=interval)
        else:
            if exchange(args, dict(identity, action="decline"))["status"] != "ok":
                raise ValueError("capacity refusal not acknowledged")
            declined = True
        if declined:
            if time.monotonic() >= end:
                raise ValueError("capacity unavailable; no task started")
            time.sleep(min(2, interval))
            continue
        if result.get("reason") == "heartbeat_lost":
            raise ValueError("lost coordinator; inspect run status before recovery")
        if exchange(args, dict(identity, action="finish", result=result))["status"] != "ok":
            raise ValueError("finish not acknowledged")
        end = time.monotonic() + args.wait


def cli(args):
    action = args.ci_command
    if action == "snapshot":
        result = snapshot(args)
    elif action == "discover":
        result = discover(args.aliases, args.slots)
    elif action == "insights":
        reports = {}
        for path in args.reports:
            report = read(path)
            repo = report["repository"]
            if repo in reports:
                raise ValueError("use one report per repository")
            reports[repo] = report
        result = ci_insights.analyse(reports, history(args.history))
    elif action in ("plan", "init"):
        result, checksum = make_plan(args)
        if action == "init" and result["complete"]:
            result = coordinate(args.state, {"action": "init", "run": args.run,
                                      "manifest": checksum, "plan": result, "lease_seconds": args.lease_seconds,
                                      "max_attempts": args.max_attempts})
        if result.get("complete") is False:
            print(json.dumps(result, allow_nan=False))
            return 1
    elif action == "worker":
        worker(args)
        return 0
    elif action == "rpc":
        raw = sys.stdin.buffer.read(MAX_REQUEST + 1)
        if len(raw) > MAX_REQUEST:
            raise ValueError("oversized request")
        result = rpc(args.state, json.loads(raw))
    else:
        result = coordinate(args.state, {"action": "status", "run": args.run})
    print(json.dumps(result, allow_nan=False))
    return int(action == "status" and result["status"] != "passed")


def register(commands):
    ci = commands.add_parser("ci", help="plan, run and verify portable CI tasks")
    ci.set_defaults(coordination_handler=cli)
    sub = ci.add_subparsers(dest="ci_command", required=True)
    for name, description in (
            ("snapshot", "measure this runner"), ("discover", "sample SSH aliases"),
            ("plan", "preview placement"), ("init", "create a run on the coordinator"),
            ("worker", "pull work for one slot"), ("rpc", "serve one trusted request on stdin"),
            ("status", "collect results; only a complete pass exits zero"),
            ("insights", "compare CI reports and task histories")):
        p = sub.add_parser(name, help=description)
        if name in ("init", "plan", "worker"):
            p.add_argument("manifest", type=Path)
        if name in ("init", "plan"):
            p.add_argument("snapshots", type=Path, nargs="+")
        if name in ("init", "plan", "insights"):
            p.add_argument("--history", type=Path, action="append", default=[])
        if name in ("init", "worker", "status"):
            p.add_argument("--run", required=True)
        if name in ("init", "worker", "status", "rpc"):
            p.add_argument("--state", type=Path, default=DEFAULT_DIR)
        if name in ("snapshot", "worker"):
            p.add_argument("--runner", required=True)
            p.add_argument("--label", action="append", default=[])
            p.add_argument("--slots", type=int, default=1)
            p.add_argument("--reserve-mib", type=int, default=512)
            p.add_argument("--speed", type=float, default=1)
            p.add_argument("--cost-per-hour", type=float)
        if name == "worker":
            p.add_argument("--slot", type=int, default=0)
            p.add_argument("--wait", type=int, default=300)
            transport = p.add_mutually_exclusive_group()
            transport.add_argument("--coordinator", metavar="SSH_ALIAS")
            transport.add_argument("--stdio", action="store_true", help="one JSON request/reply per line")
        if name == "init":
            p.add_argument("--lease-seconds", type=int, default=60)
            p.add_argument("--max-attempts", type=int, default=2)
        if name == "discover":
            p.add_argument("aliases", nargs="+")
            p.add_argument("--slots", type=int, default=1)
        if name == "insights":
            p.add_argument("reports", type=Path, nargs="*")
