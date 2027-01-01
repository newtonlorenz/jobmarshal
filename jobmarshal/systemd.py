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
    "InactiveExitTimestampMonotonic", "InactiveEnterTimestampMonotonic",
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


def transition_us(unit, field):
    """Optional systemd timestamp. Unset or unsupported values are not evidence."""
    value = str(unit.get(field, ""))
    return int(value) if len(value) <= 20 and value.isdecimal() else 0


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


def counters(path, keys, scale=1):
    values = dict.fromkeys(keys.values())
    try:
        for line in path.read_text().splitlines():
            fields = line.split()
            if len(fields) >= 2 and fields[0] in keys and fields[1].isdigit():
                values[keys[fields[0]]] = int(fields[1]) // scale
    except (OSError, ValueError):
        pass
    return values


def psi(path, mode):
    try:
        for line in path.read_text().splitlines():
            if line.startswith(mode + " "):
                values = dict(part.split("=", 1) for part in line.split()[1:])
                value = float(values["avg60"])
                if 0 <= value <= 100:
                    return value
    except (OSError, ValueError, KeyError):
        pass
    return None


def resources(jobs, *, proc=Path("/proc")):
    """Missing signals stay visible and hold jobs that depend on them."""
    result = {"disks_mib": {}, "locks": {}, "cpu_count": os.cpu_count(), "load1": None}
    try:
        result["load1"] = os.getloadavg()[0]
    except OSError:
        pass
    result.update(counters(proc / "meminfo", {"MemTotal:": "total_mib", "MemAvailable:": "available_mib",
                                               "SwapFree:": "swap_free_mib"}, 1024))
    result.update(counters(proc / "vmstat", {"pswpin": "swap_in_pages", "pswpout": "swap_out_pages"}))
    for resource, mode in (("memory", "full"), ("io", "full"), ("cpu", "some")):
        result[f"{resource}_{mode}_avg60"] = psi(proc / "pressure" / resource, mode)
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
