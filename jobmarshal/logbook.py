"""Private, expendable decision history. Only the queue can authorise work."""

import gzip
import hashlib
import json
import os
import secrets
import shutil
import tempfile
import time
import zlib

BATCH = 24  # Leave headroom in the 32-event live feed across a dispatch.
SEGMENT = 256
MAX_BYTES = 4 * 1024 * 1024  # per service, compressed
MAX_SEGMENTS = 192
MAX_DECODED = 1024 * 1024
RESERVE = 16 * 1024 * 1024
MAX_AGE = 30 * 86400
CORRUPT = (gzip.BadGzipFile, EOFError, ValueError, zlib.error, KeyError, TypeError, RecursionError)
ERRORS = (OSError, *CORRUPT)


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def folder(directory, unit):
    return directory / "decisions" / hashlib.sha256(unit.encode()).hexdigest()


def segment(sequence):
    return (sequence - 1) // SEGMENT


def read_block(path, unit, log_id):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_BYTES:
        raise ValueError("invalid decision segment")
    with gzip.open(path, "rb") as stream:
        raw = stream.read(MAX_DECODED + 1)
    if len(raw) > MAX_DECODED:
        raise ValueError("oversized decision segment")
    block = json.loads(raw)
    if not isinstance(block, dict) or not log_id or block.get("id") != log_id:
        return {}
    events = block["events"]
    if not isinstance(events, list) or len(events) > SEGMENT:
        raise ValueError("invalid decision segment")
    result = {}
    for event in events:
        if not isinstance(event, dict) or event.get("unit") != unit:
            raise ValueError("invalid decision unit")
        sequence = event["sequence"]
        if (type(sequence) is not int or segment(sequence) != int(path.stem)
                or type(event["at"]) is not int or not isinstance(event["state"], str)
                or type(event["attempt"]) is not int):
            raise ValueError("invalid decision event")
        result[sequence] = event
    return result


def write_block(path, events, log_id):
    raw = json.dumps({"id": log_id, "events": list(events.values())}, separators=(",", ":"), allow_nan=False).encode()
    if len(raw) > MAX_DECODED:
        raise ValueError("oversized decision segment")
    payload = gzip.compress(raw, compresslevel=3, mtime=0)
    if shutil.disk_usage(path.parent).free < RESERVE + len(payload):
        raise OSError("insufficient space for decision history")
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".decision-", delete=False) as file:
        temporary = file.name
        try:
            file.write(payload)
            file.flush()
            os.fsync(file.fileno())
            os.replace(temporary, path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)


def rotate(root, now):
    size = 0
    for index, path in enumerate(sorted(root.glob("*.gz"), reverse=True)):
        if not path.stem.isdecimal() or path.is_symlink():
            continue
        stat = path.stat()
        size += stat.st_size
        if index >= MAX_SEGMENTS or size > MAX_BYTES or stat.st_mtime < now - MAX_AGE:
            path.unlink()


def archive(directory, unit, row, now):
    """Checkpoint only committed events, under the existing exclusive queue lock."""
    cursor = row.get("logged_through", 0)
    live = row.get("events", [])
    pending = bool(live and live[-1]["sequence"] - cursor >= BATCH)
    if not pending and (not row.get("log_id") or now < row.get("log_cleanup", 0)):
        return
    root = folder(directory, unit)
    try:
        if not row.get("log_id"):
            row["log_id"] = secrets.token_hex(16)
        for path in (root.parent, root):
            if not path.exists():
                path.mkdir(mode=0o700)
                sync_directory(path.parent)
        # A previous process may have died before the atomic rename.
        for leftover in root.glob(".decision-*"):
            leftover.unlink()
        keys = {segment(e["sequence"]) for e in live if e["sequence"] > cursor} if pending else set()
        for key in sorted(keys):
            path = root / f"{key:016d}.gz"
            try:
                fresh = path.exists() and path.stat().st_mtime >= now - MAX_AGE
                block = read_block(path, unit, row["log_id"]) if fresh else {}
            except CORRUPT:
                # Restore known committed events. Any missing prefix remains a visible gap.
                block = {}
            for event in live:
                sequence = event["sequence"]
                if segment(sequence) == key:
                    block[sequence] = event
            write_block(path, block, row["log_id"])
        rotate(root, now)
        sync_directory(root)
    except ERRORS:
        # Never turn an optional history failure into a permission to replay.
        row["log_error"] = True
        return
    row["log_cleanup"] = now + 86400
    if pending:
        row["logged_through"] = live[-1]["sequence"]
    row.pop("log_error", None)


def page(directory, unit, row, after, through, limit):
    """Bound a read to a snapshot cursor. The live queue wins on overlap."""
    tail = {e["sequence"]: e for e in row.get("events", [])}
    last = max(tail, default=0)
    end = last if through is None else through
    if after < 0 or end < after or end > last or not 1 <= limit <= 1024:
        raise ValueError("invalid decision range or queue cursor moved backwards")
    root = folder(directory, unit)
    events = []
    cursor = after
    gap = False
    if end > after and after + 1 < min(tail, default=0):
        for path in sorted(root.glob("*.gz")):
            if not path.stem.isdecimal() or not segment(after + 1) <= int(path.stem) <= segment(end):
                continue
            try:
                if path.stat().st_mtime < time.time() - MAX_AGE:
                    continue
                block = read_block(path, unit, row.get("log_id"))
            except ERRORS:
                continue  # The missing sequence below signals a gap.
            for sequence in sorted(block):
                if cursor < sequence <= end and sequence < min(tail):
                    gap |= sequence != cursor + 1
                    events.append(block[sequence])
                    cursor = sequence
                    if len(events) == limit:
                        break
            if len(events) == limit:
                break
    for sequence in sorted(tail):
        if len(events) < limit and cursor < sequence <= end:
            gap |= sequence != cursor + 1
            events.append(tail[sequence])
            cursor = sequence
    more = cursor < end and len(events) == limit
    return {"events": events, "gap": gap or (cursor < end and not more), "more": more,
            "through": end, "log_id": row.get("log_id")}
