"""Forecast portable test work against fresh runner budgets. No execution here."""

from collections import defaultdict, deque
import math
import time

from . import capacity, evidence
from .ci_insights import identifier
from .queue import integer, number


def _index(rows, limit):
    if not isinstance(rows, list) or len(rows) > limit:
        raise ValueError(f"expected a list of at most {limit} CI records")
    result = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("expected a CI record")
        name = identifier(row.get("id"))
        labels = row.get("labels", [])
        if name in result or not isinstance(labels, list) or len(labels) > 64:
            raise ValueError(f"duplicate ID or invalid labels for {name}")
        result[name] = {**row, "labels": frozenset(identifier(label) for label in labels)}
    return result


def _forecast(tasks, runners, history):
    if not isinstance(history, list) or len(history) > 100000:
        raise ValueError("supply at most 100000 history rows, oldest first")
    recent = defaultdict(lambda: deque(maxlen=20))
    for sample in history:
        if not isinstance(sample, dict):
            raise ValueError("expected a CI history record")
        name, runner = identifier(sample.get("id")), identifier(sample.get("runner"))
        if name not in tasks or sample.get("status") != "passed":
            continue
        elapsed, peak = sample.get("seconds"), sample.get("memory_mib")
        if not number(elapsed, 0, 604800) or (peak is not None and not integer(peak, 0, 10**9)):
            raise ValueError(f"invalid successful CI sample for {name}")
        speed = sample.get("speed", runners.get(runner, {}).get("speed", 1))
        if not number(speed, .01, 100):
            raise ValueError("invalid historical speed")
        recent[name].append((max(.001, elapsed) * speed, peak or 0))

    for name, task in tasks.items():
        seconds, memory = task.get("seconds", 60), task.get("memory_mib", 512)
        priority, replay = task.get("priority", 0), task.get("replay_safe", False)
        if (task.keys() - {"id", "seconds", "memory_mib", "priority", "labels", "replay_safe"}
                or not number(seconds, .001, 604800) or not integer(memory, 1, 10**9)
                or not integer(priority, 0, 10**6) or type(replay) is not bool):
            raise ValueError(f"invalid CI task {name}")
        samples = recent[name]
        if samples:
            seconds = evidence.percentile([value for value, _ in samples], percentage=75)
            memory = max(memory, math.ceil(max(peak for _, peak in samples) * 1.25))
        task.update(seconds=seconds, memory_mib=memory, priority=priority, replay_safe=replay,
                    samples=len(samples))


class _Runner:
    """One memory reservation per serial slot, independent of predicted finish times."""

    def __init__(self, row, spec, now):
        self.name = row["id"]
        self.labels = row["labels"]
        self.checked = row.get("checked_at")
        self.available = row.get("available_mib")
        self.reserve = row.get("reserve_mib", 512)
        self.count = row.get("slots", 0)
        self.speed = row.get("speed", 1)
        self.rate = row.get("cost_per_hour")
        self.blocked = None
        if (not integer(self.reserve, 0, 10**9) or not integer(self.count, 0, 1024)
                or (self.available is not None and not integer(self.available, 0, 10**9))
                or (self.checked is not None and not integer(self.checked, 0, 2**63 - 1))
                or not number(self.speed, .01, 100) or type(row.get("online", True)) is not bool
                or (self.rate is not None and not number(self.rate, 0, 10**6))):
            raise ValueError(f"invalid runner capacity for {self.name}")
        if not row.get("online", True):
            self.blocked = "offline"
        elif not integer(self.checked, now - 60, now + 5):
            self.blocked = "missing, stale or future snapshot"
        elif not self.count:
            self.blocked = "no free slots"
        elif self.available is None or self.available <= self.reserve:
            self.blocked = "unknown or insufficient memory"
        elif spec.get("objective") == "cost" and self.rate is None:
            self.blocked = "unknown rate"
        self.signals = {}
        for key in capacity.PRESSURES:
            value, maximum = row.get(key), spec.get("max_" + key)
            if value is not None and not capacity.percentage(value):
                raise ValueError(f"invalid runner pressure for {self.name}")
            if maximum is not None and (value is None or value > maximum):
                self.blocked = self.blocked or f"missing or excessive {key}"
            if value is not None:
                self.signals[key] = value

    def fits(self, task):
        return (not self.blocked and task["labels"] <= self.labels
                and task["memory_mib"] <= self.available - self.reserve)

    def reset(self, tasks):
        self.loads = [0.] * self.count
        self.peaks = [0] * self.count
        self.finish = self.reserved = self.largest = 0
        # Always leave one slot able to take the largest compatible test.
        # Otherwise several small early tests can strand a later memory-heavy test.
        self.required = max((t["memory_mib"] for t in tasks if self.fits(t)), default=0)

    def place(self, index, memory, finish):
        self.reserved += max(0, memory - self.peaks[index])
        self.peaks[index] = max(self.peaks[index], memory)
        self.largest = max(self.largest, memory)
        self.loads[index] = finish
        self.finish = max(self.finish, finish)

    def choices(self, task):
        if not self.fits(task):
            return
        memory = task["memory_mib"]
        for index, load in enumerate(self.loads):
            reserved = self.reserved + max(0, memory - self.peaks[index])
            if reserved + self.required - max(self.largest, memory) <= self.available - self.reserve:
                finish = load + task["seconds"] / self.speed
                yield index, finish

    def summary(self):
        return {"id": self.name, "checked_at": self.checked, "slots": self.count,
                "available_mib": self.available, "reserve_mib": self.reserve, "held": self.blocked,
                "slot_peaks_mib": self.peaks, "slot_seconds": [round(x, 6) for x in self.loads],
                "cost_per_hour": self.rate, "pressure": self.signals}


def _schedule(tasks, runners, objective):
    for runner in runners:
        runner.reset(tasks)
    assignments, held = [], []
    offset = 0
    count = sum(r.count for r in runners)
    for task in tasks:
        best = None
        position = 0
        for runner in runners:
            for index, finish in runner.choices(task):
                if objective == "round_robin":
                    score = (position + index - offset) % count
                elif objective == "cost":
                    score = (max(0, finish - runner.finish) * runner.rate, finish)
                else:
                    score = finish
                if best is None or score < best[0]:
                    best = score, runner, index, finish
                    next_offset = position + index + 1
            position += runner.count
        if best is None:
            reasons = {r.name: r.blocked or ("labels" if not task["labels"] <= r.labels else "memory")
                       for r in runners}
            held.append({"id": task["id"], "reasons": reasons or {"fleet": "no runners"}})
            continue
        _, runner, slot, finish = best
        offset = next_offset
        assignments.append({"id": task["id"], "runner": runner.name, "slot": slot,
                            "seconds": round(finish - runner.loads[slot], 6),
                            "memory_mib": task["memory_mib"], "samples": task["samples"],
                            "priority": task["priority"], "replay_safe": task["replay_safe"]})
        runner.place(slot, task["memory_mib"], finish)
    elapsed = max((r.finish for r in runners), default=0)
    cost = sum(r.finish * (r.rate or 0) for r in runners) / 3600
    unknown = any(r.finish and r.rate is None for r in runners)
    return {"assignments": assignments, "held": held, "complete": not held,
            "estimated_seconds": None if held else round(elapsed, 6),
            "estimated_cost": None if held or unknown else round(cost, 8),
            "runners": [r.summary() for r in runners]}


def plan(spec, now=None):
    """Plan a single manifest. Use actual UNIX time except for offline replay."""
    now = int(time.time()) if now is None else now
    gates = {"max_" + key for key in capacity.PRESSURES}
    if (not isinstance(spec, dict) or not integer(now, 0, 2**63 - 1)
            or spec.keys() - gates - {"tasks", "runners", "history", "objective"}
            or any(not capacity.percentage(spec[key]) for key in gates & spec.keys())
            or spec.get("objective", "time") not in ("time", "cost")):
        raise ValueError("invalid CI planning settings")
    tasks = _index(spec.get("tasks"), 20000)
    rows = _index(spec.get("runners"), 64)
    runners = [_Runner(rows[name], spec, now) for name in sorted(rows)]
    if not tasks or len(tasks) * sum(r.count for r in runners) > 5000000:
        raise ValueError("expected a nonempty CI workload within 5000000 task-slot pairs")
    _forecast(tasks, rows, spec.get("history", []))
    # Compare like-for-like pressure readings only. Missing gated readings already hold.
    common = set(capacity.PRESSURES)
    for runner in runners:
        if not runner.blocked:
            common.intersection_update(runner.signals)
    for runner in runners:
        if not runner.blocked:
            stall = max((runner.signals[key] for key in common), default=0)
            runner.speed *= max(.01, 1 - stall / 100)

    objective = spec.get("objective", "time")
    ordered = sorted(tasks.values(), key=lambda t: -t["priority"])
    baseline = _schedule(ordered, runners, "round_robin")
    ordered.sort(key=lambda t: (-t["priority"], -t["seconds"], t["id"]))
    result = _schedule(ordered, runners, objective)
    # Longest-first can lose even on two identical slots, e.g. 2,3,2,3,2.
    metric = "estimated_cost" if objective == "cost" else "estimated_seconds"
    strategy = "longest_first"
    if result["complete"] and baseline[metric] < result[metric]:
        result, strategy = baseline, "round_robin"
    result.update(objective=objective, strategy=strategy, baseline_seconds=baseline["estimated_seconds"],
                  baseline_cost=baseline["estimated_cost"])
    # All fallback tasks on a runner share its largest slot. Two simultaneous
    # failovers cannot both spend the memory remaining above the planned peaks.
    fallback = {}
    for row in result["runners"]:
        if not row["held"]:
            peaks = row["slot_peaks_mib"]
            fallback[row["id"]] = peaks.index(max(peaks))
    for item in result["assignments"]:
        item["alternatives"] = [
            {"runner": r.name, "slot": fallback[r.name]} for r in runners
            if item["replay_safe"] and r.name != item["runner"] and r.fits(tasks[item["id"]])
        ]
    return result
