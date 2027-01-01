"""Measure and run commands from a trusted local test manifest on a Unix worker."""

import math
import os
import re
import signal
import subprocess
import sys
import threading
import time
from contextlib import contextmanager

from . import capacity, coordination, queue, systemd
from .ci_insights import identifier


def darwin_free_mib():
    """Only free pages. The kernel may reclaim more, but the worker cannot count on it."""
    try:
        stats = subprocess.check_output(["/usr/bin/vm_stat"], timeout=3, text=True, stderr=subprocess.DEVNULL)
        size = re.search(r"page size of (\d+) bytes", stats)
        free = re.search(r"^Pages free:\s*(\d+)", stats, re.MULTILINE)
        if size and free:
            return int(size[1]) * int(free[1]) // (1024 * 1024)
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    return 0


def snapshot(runner, *, slots, reserve_mib=0, labels=(), cost_per_hour=None, speed=1):
    """Report CPU slots and unreserved headroom separately. A broken probe offers no work."""
    identifier(runner)
    if (not queue.integer(slots, 1, 1024) or not queue.integer(reserve_mib, 0, 10**9)
            or not isinstance(labels, (list, tuple)) or len(labels) > 64
            or not queue.number(speed, .01, 100)
            or (cost_per_hour is not None and not queue.number(cost_per_hour, 0, 10**6))):
        raise ValueError("invalid runner settings")
    checked = int(time.time())
    try:
        limits = coordination.worker_capacity(slots, 1, reserve_mib)
        available = limits["available_mib"]
        if available is None and sys.platform == "darwin":
            available = darwin_free_mib()
        cpus = min(slots, limits["cpu_slots"]) if available else 0
    except (OSError, ValueError, IndexError):
        available, cpus = 0, 0
    signals = systemd.resources([])
    pressure = {key: signals[key] for key in capacity.PRESSURES if capacity.percentage(signals.get(key))}
    return {"id": runner, "checked_at": checked, "slots": cpus, "available_mib": available or 0,
            "reserve_mib": reserve_mib, "labels": [identifier(label) for label in labels],
            "speed": speed, "cost_per_hour": cost_per_hour, **pressure}


def renew(heartbeat, timeout):
    """A missing response is a loss of ownership, even if the transport hangs."""
    received = threading.Event()
    accepted = False

    def send():
        nonlocal accepted
        try:
            accepted = heartbeat() is not False
        except Exception:
            # Callback errors can contain private transport details.
            pass
        finally:
            received.set()

    threading.Thread(target=send, daemon=True).start()
    return received.wait(timeout) and accepted


def kill_group(pid):
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


@contextmanager
def cancellation():
    """Let the worker unwind and reap its task on ordinary CI cancellation."""
    def abort(number, frame):
        raise SystemExit(128 + number)

    previous = {}
    if threading.current_thread() is threading.main_thread():
        for number in (signal.SIGTERM, signal.SIGHUP):
            if signal.getsignal(number) == signal.SIG_DFL:
                previous[number] = signal.signal(number, abort)
    try:
        yield
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)


def execute(task, runner, heartbeat=None, interval=10):
    """Run one local argv. Keep commands, task output and transport errors out of the result."""
    if not isinstance(task, dict):
        raise ValueError("expected local task")
    command = task.get("argv")
    timeout = task.get("timeout_seconds", 600)
    if (not isinstance(command, list) or not command or not command[0]
            or any(not isinstance(part, str) or "\x00" in part for part in command)
            or not queue.number(timeout, .001, 86400) or not queue.number(interval, .001, 86400)):
        raise ValueError("invalid local command or timeout")
    result = {"id": identifier(task.get("id")), "runner": identifier(runner), "status": "error",
              "memory_mib": 0, "cpu_seconds": 0, "exit_code": None}
    start = time.monotonic()
    deadline = start + timeout
    with cancellation():
        if heartbeat is not None and not renew(heartbeat, min(interval, timeout)):
            return {**result, "reason": "heartbeat_lost", "seconds": time.monotonic() - start}
        if time.monotonic() >= deadline:
            return {**result, "reason": "timeout", "seconds": time.monotonic() - start}
        try:
            process = subprocess.Popen(command, start_new_session=True, stdin=subprocess.DEVNULL,
                                       stdout=2, stderr=2)
        except (OSError, ValueError):
            return {**result, "reason": "launch_failed", "seconds": time.monotonic() - start}
        stopped = False
        try:
            next_beat = time.monotonic() + interval if heartbeat is not None else math.inf
            poll = .001
            while True:
                # wait4 attributes usage to this command even when multiple slots run concurrently.
                pid, status, usage = os.wait4(process.pid, os.WNOHANG)
                if pid:
                    break
                now = time.monotonic()
                if now >= deadline:
                    result["reason"] = "timeout"
                elif now >= next_beat:
                    if renew(heartbeat, min(interval, deadline - now)):
                        next_beat = now + interval
                        continue
                    result["reason"] = "heartbeat_lost"
                else:
                    time.sleep(min(poll, deadline - now, next_beat - now))
                    poll = min(.05, poll * 2)
                    continue
                kill_group(process.pid)
                stopped = True
                _, status, usage = os.wait4(process.pid, 0)
                break
            process.returncode = os.waitstatus_to_exitcode(status)
        finally:
            # A command may exit while leaving a child in the same process group.
            if not stopped:
                kill_group(process.pid)
            if process.returncode is None:
                process.wait()

    code = process.returncode
    result.update(exit_code=code, seconds=time.monotonic() - start,
                  memory_mib=math.ceil(usage.ru_maxrss / (1024**2 if sys.platform == "darwin" else 1024)),
                  cpu_seconds=usage.ru_utime + usage.ru_stime)
    if "reason" not in result:
        if code < 0:
            result["reason"] = "signal"
        else:
            result["status"] = "passed" if code == 0 else "failed"
    return result
