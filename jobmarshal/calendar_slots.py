"""Expand nominal calendar opportunities with the host's own systemd parser."""

from datetime import datetime, timezone
import json
import os
import re
import subprocess

from . import queue, systemd


def rules(timer):
    if not queue.UNIT.fullmatch(timer) or not timer.endswith(".timer"):
        raise ValueError("specify one timer unit")
    raw = systemd.systemctl("show", "-p", "LoadState", "-p", "TimersCalendar",
                            "-p", "TimersMonotonic", "--", timer)
    calendars = []
    if "LoadState=loaded" not in raw.splitlines():
        raise ValueError("timer is not loaded")
    for line in raw.splitlines():
        if line.startswith("TimersMonotonic=") and line != "TimersMonotonic=":
            raise ValueError("relative or mixed timer requires independent schedule evidence")
        if line.startswith("TimersCalendar="):
            match = re.fullmatch(r"TimersCalendar=\{ OnCalendar=([^;{}]+?) ; next_elapse=[^{}]*\}", line)
            if not match:
                raise ValueError("unrecognised timer calendar")
            calendars.append(match[1])
    if not calendars:
        raise ValueError("no calendar found")
    return calendars


def parse(output):
    rows = []
    normalised = False
    for line in output.splitlines():
        label, _, value = line.strip().partition(": ")
        if label == "Normalized form":
            if normalised or re.search(r"\d\.\d", value):
                raise ValueError("expected one whole-second systemd calendar")
            normalised = True
        elif label == "Next elapse" or label.startswith("Iteration #"):
            if value == "never" and not rows and normalised:
                return []
            expected = "Iteration #" + str(len(rows) + 1) if rows else "Next elapse"
            if label != expected:
                raise ValueError("calendar iteration gap")
            rows.append(value)
        elif label == "(in UTC)" and rows:
            rows[-1] = value
    if not normalised or not rows:
        raise ValueError("unrecognised systemd calendar output")
    result = []
    for value in rows:
        stamp = datetime.strptime(value[4:], "%Y-%m-%d %H:%M:%S UTC")
        result.append(int(stamp.replace(tzinfo=timezone.utc).timestamp()))
    return result


def expand(calendars, since, before):
    if not 0 < since < before or not 1 <= len(calendars) <= 32:
        raise ValueError("supply a positive half-open time window and 1 to 32 calendar rules")
    times = set()
    pages = 0
    env = dict(os.environ, LC_ALL="C", SYSTEMD_COLORS="0", SYSTEMD_PAGER="cat")
    env.pop("TZ", None)  # Match the system manager's local timezone.
    for rule in calendars:
        cursor = since - 1
        while cursor < before:
            pages += 1
            if pages > 128:
                raise ValueError("calendar expansion too large, split the window")
            output = subprocess.run(
                ["systemd-analyze", "calendar", f"--base-time=@{cursor}", "--iterations=256", "--", rule],
                check=True, text=True, stdout=subprocess.PIPE, timeout=10, env=env).stdout
            page = parse(output)
            if not page:
                break
            for stamp in page:
                if stamp <= cursor:
                    raise ValueError("calendar did not advance")
                cursor = stamp
                if stamp >= before:
                    break
                times.add(stamp)
    return sorted(times)


def report(args):
    print(json.dumps(expand(rules(args.timer) if args.timer else args.on_calendar, args.since, args.before)))
    return 0


def register(commands):
    command = commands.add_parser("calendar", help="expand nominal systemd slots into an expected JSON array")
    source = command.add_mutually_exclusive_group(required=True)
    source.add_argument("--timer", help="loaded calendar-only timer on this host")
    source.add_argument("--on-calendar", action="append", help="historical OnCalendar expression, repeatable")
    command.add_argument("--since", type=int, required=True, help="first included Unix second")
    command.add_argument("--before", type=int, required=True, help="first excluded Unix second")
    command.set_defaults(coordination_handler=report)
