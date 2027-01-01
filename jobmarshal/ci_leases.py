"""One trusted coordinator per fleet. Workers submit data, never shell commands."""

import hashlib
import json
import re
import secrets
import sqlite3
import time
from collections import Counter
from contextlib import closing
from pathlib import Path

from .ci_insights import identifier
from .queue import integer, number


def placement(row):
    if not isinstance(row, dict) or not integer(row.get("slot"), 0, 1023):
        raise ValueError("invalid CI runner slot")
    return identifier(row.get("runner")), row["slot"]


def initialise(db, request, run, existing, now):
    plan = request.get("plan")
    manifest = request.get("manifest")
    ttl = request.get("lease_seconds", 60)
    limit = request.get("max_attempts", 2)
    if (not isinstance(plan, dict) or plan.get("held") not in (None, [])
            or plan.get("complete", True) is not True
            or not isinstance(plan.get("assignments"), list) or not 1 <= len(plan["assignments"]) <= 20000
            or not isinstance(plan.get("runners", []), list) or len(plan.get("runners", [])) > 64
            or not integer(ttl, 1, 86400) or not integer(limit, 1, 100)
            or (manifest is not None and (not isinstance(manifest, str)
                                         or not re.fullmatch("[a-f0-9]{64}", manifest)))):
        raise ValueError("initialisation requires a complete plan and valid lease settings")
    assignments = plan["assignments"]
    reserves, budgets, rates = {}, {}, {}
    for runner in plan.get("runners", []):
        if not isinstance(runner, dict) or not integer(runner.get("reserve_mib"), 0, 10**9):
            raise ValueError("invalid runner memory reserve")
        name = identifier(runner.get("id"))
        if name in reserves:
            raise ValueError("duplicate runner")
        rates[name] = runner.get("cost_per_hour")
        if rates[name] is not None and not number(rates[name], 0, 10**6):
            raise ValueError("invalid hourly runner cost")
        reserves[name] = runner["reserve_mib"]
        available = runner.get("available_mib")
        if not runner.get("held") and integer(available, reserves[name], 10**9):
            budgets[name] = available - reserves[name]
    # Re-opening a run must preserve its policy, including standby reserves.
    # Avoid reading all assignments on every heartbeat or claim.
    payload = json.dumps(assignments, sort_keys=True, allow_nan=False).encode()
    encoded = json.dumps({"digest": hashlib.sha256(payload).hexdigest(),
                          "reserves": reserves, "budgets": budgets, "rates": rates}, sort_keys=True)
    if existing:
        if (existing["plan"], existing["ttl"], existing["attempts"], existing["manifest"]) != (
                encoded, ttl, limit, manifest):
            raise ValueError("run already bound to another plan, manifest or lease policy")
        return
    db.execute("INSERT INTO runs VALUES (?,?,?,?,?,?)", (run, encoded, ttl, limit, manifest, now))
    seen = set()
    for position, row in enumerate(assignments):
        primary = placement(row)
        name = identifier(row.get("id"))
        safe = row.get("replay_safe", False)
        alternatives = row.get("alternatives", [])
        memory = row.get("memory_mib")
        priority = row.get("priority", 0)
        if (type(safe) is not bool or not isinstance(alternatives, list)
                or not integer(priority, 0, 10**6) or len(alternatives) > 64 or name in seen or not integer(memory, 1, 10**12)):
            raise ValueError("duplicate task or invalid resource or replay policy")
        seen.add(name)
        db.execute("""INSERT INTO tasks (run,id,position,memory,priority,remaining,state)
                      VALUES (?,?,?,?,?,?,'queued')""", (run, name, position, memory, priority, limit if safe else 1))
        targets = {placement(other) for other in alternatives} if safe else set()
        for runner, slot in targets | {primary}:
            if memory > budgets.get(runner, 0):
                raise ValueError("assignment requires an eligible runner with sufficient headroom")
            db.execute("INSERT INTO routes VALUES (?,?,?,?,?)",
                       (run, name, runner, slot, (runner, slot) != primary))


def usage(db, run, now):
    """Union this run's launch intervals per runner, including expired attempts."""
    plan, = db.execute("SELECT plan FROM runs WHERE run=?", (run,)).fetchone()
    rates = json.loads(plan)["rates"]
    busy, reached, replays = Counter(), {}, 0
    spans = db.execute("""SELECT runner,started,ended,attempt FROM activity WHERE run=?
                          UNION ALL SELECT runner,started,?,attempt FROM tasks
                          WHERE run=? AND state='leased' AND started IS NOT NULL
                          ORDER BY runner,started""", (run, now, run))
    for runner, start, end, attempt in spans:
        left = max(start, reached.get(runner, start))
        busy[runner] += max(0, end - left)
        reached[runner] = max(left, end)
        replays += int(attempt > 1)
    cost = None
    if all(rates[name] is not None for name in busy):
        cost = round(sum(seconds * rates[name] for name, seconds in busy.items()) / 3600, 8)
    return {"runner_busy_seconds": {name: round(seconds, 6) for name, seconds in busy.items()},
            "busy_seconds": round(sum(busy.values()), 6), "estimated_cost": cost, "replays": replays}


def summary(db, run, manifest, now):
    tasks, results = [], []
    for row in db.execute("""SELECT id,state,attempt,runner,slot,expires,result
                             FROM tasks WHERE run=? ORDER BY position""", (run,)):
        task = dict(row)
        result = task.pop("result")
        if result is not None:
            results.append(json.loads(result))
        tasks.append(task)
    counts = Counter({state: 0 for state in ("queued", "leased", "uncertain", "passed", "failed", "error")})
    counts.update(task["state"] for task in tasks)
    pending = counts["leased"] + counts["queued"]
    # Each original assignment has exactly one primary route. A missing
    # mutable task row or receipt can never turn a partial build green.
    expected, = db.execute("SELECT COUNT(*) FROM routes WHERE run=? AND standby=0", (run,)).fetchone()
    if not tasks or len(tasks) != expected or len(results) != counts["passed"] + counts["failed"] + counts["error"]:
        raise ValueError("incomplete coordinator records")
    if pending:
        status = "pending"
    elif counts["uncertain"]:
        status = "uncertain"
    elif counts["passed"] == len(tasks):
        status = "passed"
    else:
        status = "failed"
    return {"run": run, "manifest": manifest, "status": status, "tasks": tasks, "results": results,
            "pending": pending, "counts": {**counts, "pending": pending}, **usage(db, run, now)}


def idle_state(db, run):
    pending = db.execute("SELECT 1 FROM tasks WHERE run=? AND state IN ('queued','leased') LIMIT 1",
                         (run,)).fetchone()
    return {"status": "idle" if pending else "done"}


def free_memory(db, runner, budget, *, started_only):
    """Honour the smallest active budget on this runner across all runs."""
    used, active = db.execute("""SELECT coalesce(sum(memory),0), min(budget)
                                 FROM tasks WHERE state='leased' AND runner=?
                                 AND (NOT ? OR started IS NOT NULL)""", (runner, started_only)).fetchone()
    return (min(budget, active) if active is not None else budget) - used


def claim(db, job, runner, slot, worker, now):
    run, ttl = job["run"], job["ttl"]
    # One physical slot across all runs. A lost claim response can be read
    # again without extending the lease or starting another attempt.
    lease = db.execute("""SELECT * FROM tasks WHERE state='leased' AND runner=? AND slot=?""",
                       (runner, slot)).fetchone()
    if lease is not None and lease["run"] != run:
        return idle_state(db, run)
    if lease is not None and lease["worker"] != worker:
        return {"status": "idle"}
    policy = json.loads(job["plan"])
    if lease is None:
        budget = policy["budgets"].get(runner, 0)
        free = free_memory(db, runner, budget, started_only=False)
        row = db.execute("""SELECT t.id FROM routes r JOIN tasks t ON t.run=r.run AND t.id=r.id
                            WHERE r.run=? AND r.runner=? AND r.slot=? AND t.state='queued'
                            AND (r.standby=0 OR t.attempt>0 OR ? >= ?)
                            AND t.memory<=?
                            ORDER BY t.priority DESC,r.standby,t.position LIMIT 1""",
                         (run, runner, slot, now, job["created"] + ttl, free)).fetchone()
        if row is None:
            return idle_state(db, run)
        db.execute("""UPDATE tasks SET state='leased', runner=?,slot=?,worker=?,token=?,expires=?,
                      attempt=attempt+1, remaining=remaining-1, budget=?,started=NULL WHERE run=? AND id=?""",
                   (runner, slot, worker, secrets.token_hex(24), now + ttl, budget, run, row["id"]))
        lease = db.execute("SELECT * FROM tasks WHERE run=? AND id=?", (run, row["id"])).fetchone()
    return {"status": "leased", "run": run, "id": lease["id"], "runner": runner, "slot": slot,
            "worker": worker, "token": lease["token"], "attempt": lease["attempt"],
            "reserve_mib": policy["reserves"][runner], "memory_mib": lease["memory"],
            "lease_seconds": ttl, "expires_at": lease["expires"]}


def validate_result(result, name, runner):
    fields = {"id", "runner", "status", "seconds", "memory_mib", "cpu_seconds", "exit_code", "reason"}
    if (not isinstance(result, dict) or result.keys() - fields
            or result.get("id") != name or result.get("runner") != runner
            or result.get("status") not in ("passed", "failed", "error")
            or not number(result.get("seconds"), 0, 10**9)
            or result.get("memory_mib") is not None and not number(result["memory_mib"], 0, 10**12)
            or result.get("cpu_seconds") is not None and not number(result["cpu_seconds"], 0, 10**12)
            or result.get("exit_code") is not None and not integer(result["exit_code"], -2**31, 2**31 - 1)
            or result["status"] == "passed" and (result.get("exit_code") != 0 or "reason" in result)
            or not isinstance(result.get("reason", ""), str) or len(result.get("reason", "")) > 512):
        raise ValueError("invalid CI result")
    return json.dumps(result, sort_keys=True, allow_nan=False)


def release_unstarted(db, lease):
    # Keep the identity so a repeat decline can be acknowledged until the next claim.
    if lease["started"] is not None or lease["state"] not in ("leased", "queued"):
        raise ValueError("cannot decline a started task")
    if lease["state"] == "leased":
        db.execute("""UPDATE tasks SET state='queued', expires=NULL, attempt=attempt-1, remaining=remaining+1
                      WHERE run=? AND id=?""", (lease["run"], lease["id"]))


def heartbeat(db, lease, request, now, ttl):
    if lease["state"] != "leased":
        raise ValueError("lease already finished")
    budget = lease["budget"]
    if lease["started"] is None:
        headroom = request.get("headroom_mib")
        if not integer(headroom, 0, 10**9):
            raise ValueError("first heartbeat requires fresh headroom_mib")
        # A concurrent wave of unstarted claims must not block every launch.
        # Only previously authorised launches compete for this fresh sample.
        budget = min(budget, headroom)
        if lease["memory"] > free_memory(db, lease["runner"], budget, started_only=True):
            release_unstarted(db, lease)
            return {"status": "declined", "id": lease["id"]}
    expires = max(lease["expires"], now + ttl)
    db.execute("""UPDATE tasks SET expires=?, started=coalesce(started,?), budget=? WHERE run=? AND id=?""",
               (expires, now, budget, lease["run"], lease["id"]))
    return {"status": "ok", "id": lease["id"], "expires_at": expires}


def apply(db, request, now):
    action = request.get("action")
    run = identifier(request.get("run"))
    job = db.execute("SELECT * FROM runs WHERE run=?", (run,)).fetchone()
    if action == "init":
        initialise(db, request, run, job, now)
        return summary(db, run, request.get("manifest"), now)
    if job is None:
        raise ValueError("unknown CI run")
    if action == "status":
        return summary(db, run, job["manifest"], now)
    if job["manifest"] != request.get("manifest"):
        raise ValueError("worker manifest differs from the initialised run")
    runner, slot = placement(request)
    worker = identifier(request.get("worker"))
    if action == "claim":
        return claim(db, job, runner, slot, worker, now)
    if action not in ("finish", "heartbeat", "decline"):
        raise ValueError("unknown CI lease action")
    name = identifier(request.get("id"))
    lease = db.execute("SELECT * FROM tasks WHERE run=? AND id=?", (run, name)).fetchone()
    if (lease is None or not lease["token"] or lease["token"] != request.get("token")
            or (lease["runner"], lease["slot"], lease["worker"]) != (runner, slot, worker)):
        raise ValueError("stale or foreign CI lease")
    if action == "decline":
        release_unstarted(db, lease)
        return {"status": "ok", "id": name}
    if action == "heartbeat":
        return heartbeat(db, lease, request, now, job["ttl"])
    if lease["started"] is None:
        raise ValueError("finish requires an accepted launch heartbeat")
    result = request.get("result")
    encoded = validate_result(result, name, runner)
    if lease["state"] == "leased":
        db.execute("INSERT INTO activity VALUES (?,?,?,?,?)", (run, runner, lease["started"], now, lease["attempt"]))
        db.execute("UPDATE tasks SET state=?,result=?,expires=NULL WHERE run=? AND id=?",
                   (result["status"], encoded, run, name))
    elif lease["result"] != encoded:
        raise ValueError("conflicting CI result")
    return {"status": "ok", "id": name}


def handle(directory, request, now=None):
    """Serialise decisions on the coordinator clock. Commit before the caller can see a token."""
    if not isinstance(request, dict):
        raise ValueError("expected a CI request")
    directory = Path(directory)
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / "ci-leases.sqlite3"
    if not path.exists():
        path.touch(mode=0o600)
    try:
        with closing(sqlite3.connect(path, timeout=15)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            if not number(now, 0, 10**12):
                raise ValueError("invalid coordinator time")
            db.execute("""CREATE TABLE IF NOT EXISTS runs
                          (run TEXT PRIMARY KEY, plan TEXT, ttl INTEGER, attempts INTEGER, manifest TEXT, created REAL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS tasks
                          (run TEXT, id TEXT, position INTEGER, memory INTEGER, remaining INTEGER, state TEXT,
                           priority INTEGER, budget INTEGER, started REAL,
                           attempt INTEGER DEFAULT 0, runner TEXT, slot INTEGER, worker TEXT, token TEXT,
                           expires REAL, result TEXT, PRIMARY KEY(run,id))""")
            db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS occupied ON tasks(runner,slot) WHERE state='leased'""")
            db.execute("""CREATE TABLE IF NOT EXISTS routes
                          (run TEXT, id TEXT, runner TEXT, slot INTEGER, standby INTEGER,
                           PRIMARY KEY(run,runner,slot,id))""")
            db.execute("""CREATE TABLE IF NOT EXISTS activity
                          (run TEXT, runner TEXT, started REAL, ended REAL, attempt INTEGER)""")
            db.execute("""CREATE INDEX IF NOT EXISTS history ON activity(run,runner,started)""")
            db.execute("""INSERT INTO activity SELECT run,runner,started,expires,attempt FROM tasks
                          WHERE state='leased' AND started IS NOT NULL AND expires<=?""", (now,))
            # An expiry consumes a previously issued attempt. Never infer that
            # a disappeared process stopped, or that its work was successful.
            db.execute("""UPDATE tasks SET state=CASE WHEN remaining>0 THEN 'queued' ELSE 'uncertain' END,
                          token=NULL, expires=NULL WHERE state='leased' AND expires<=?""", (now,))
            return apply(db, request, now)
    except sqlite3.Error as exc:
        raise ValueError("CI coordinator store unavailable") from exc
