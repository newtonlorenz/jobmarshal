"""Read systemd and Linux resource counters without inspecting job output."""

import json
import os
import shutil
import stat
import subprocess
import time
from pathlib import Path


PROPERTIES = (
    "Id", "LoadState", "ActiveState", "SubState", "Job", "Result",
    "Type", "Restart", "RemainAfterExit", "ExecMainStartTimestampMonotonic",
    "ExecMainExitTimestampMonotonic", "ExecMainCode", "ExecMainStatus",
    "MemoryCurrent", "MemoryHigh", "MemoryMax", "MemoryPeak", "NRestarts", "CPUUsageNSec", "SuccessExitStatus",
)


def systemctl(*args):
    return subprocess.run(
        ("systemctl", "--no-pager", *args), check=True, text=True,
        encoding="utf-8", stdout=subprocess.PIPE, timeout=15,
    ).stdout


def units(names):
    if not names:
        return {}
    raw = systemctl("show", "--all", "--property=" + ",".join(PROPERTIES), "--", *sorted(names))
    rows = {}
    for block in raw.strip().split("\n\n"):
        row = dict(line.split("=", 1) for line in block.splitlines() if "=" in line)
        if "Id" in row:
            rows[row["Id"]] = row
    if missing := names - rows.keys():
        raise ValueError(f"systemd did not return these exact unit names: {', '.join(sorted(missing))}")
    return rows


def timers():
    return {
        row["unit"]: row for row in json.loads(systemctl("list-timers", "--all", "--output=json"))
    }


def start(unit):
    systemctl("start", "--no-block", "--job-mode=fail", "--", unit)


def busy(row):
    return bool(row.get("Job")) or row["ActiveState"] not in {"inactive", "failed"}


def managed(row):
    return (
        row["LoadState"] == "loaded"
        and row["Type"] == "oneshot"
        and row["Restart"] == "no"
        and row["RemainAfterExit"] == "no"
    )


def monotonic_us():
    return time.monotonic_ns() // 1000


def boot():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def lock_holder(path):
    item = path.stat()
    if not (stat.S_ISREG(item.st_mode) or stat.S_ISDIR(item.st_mode)):
        raise ValueError(f"lock path is neither a file nor a directory: {path}")
    for line in Path("/proc/locks").read_text().splitlines():
        # A waiter is prefixed by '->'. Only the holder blocks admission.
        fields = line.split()
        if len(fields) < 6 or fields[1] == "->":
            continue
        major, minor, inode = fields[5].split(":")
        if (int(major, 16), int(minor, 16), int(inode)) == (
            os.major(item.st_dev), os.minor(item.st_dev), item.st_ino,
        ):
            return {"held": True, "pid": int(fields[4]), "type": fields[1]}
    return {"held": False}


def resources(jobs):
    """Missing signals stay visible and hold jobs that depend on them."""
    result = {"available_mib": None, "memory_full_avg60": None, "disks_mib": {}, "locks": {}}
    result["cpu_count"] = os.cpu_count()
    result["load1"] = None
    try:
        result["load1"] = os.getloadavg()[0]
    except OSError:
        pass
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemAvailable:"):
                result["available_mib"] = int(line.split()[1]) // 1024
        for line in Path("/proc/pressure/memory").read_text().splitlines():
            if line.startswith("full "):
                values = dict(part.split("=", 1) for part in line.split()[1:])
                result["memory_full_avg60"] = float(values["avg60"])
    except OSError:
        pass
    for path in {path for job in jobs for path in job["min_free_mib"]}:
        try:
            result["disks_mib"][path] = shutil.disk_usage(path).free // (1024 ** 2)
        except OSError:
            result["disks_mib"][path] = None
    for path in {path for job in jobs for path in job["locks"]}:
        try:
            result["locks"][path] = lock_holder(Path(path))
        except OSError:
            result["locks"][path] = None
    return result
