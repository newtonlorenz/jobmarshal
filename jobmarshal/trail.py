"""Filter a bounded private decision history without exposing application logs."""

from collections import Counter
import json
import re

from . import queue


def search(directory, unit, *, since=0, request=None, state=None, classification=None, limit=100):
    if not 1 <= limit <= 1000 or since < 0:
        raise ValueError("invalid timeline bounds")
    page = queue.decisions(directory, unit, limit=1024)
    end, log_id = page["through"], page["log_id"]
    cursor = matches = 0
    gap = False
    events = []
    counts = Counter()
    while True:
        if page["log_id"] != log_id or page["through"] != end:
            raise ValueError("decision log changed during export")
        gap |= page["gap"]
        for event in page["events"]:
            cursor = event["sequence"]
            if (event["at"] < since or request is not None and event.get("requested_at") != request
                    or state and state != event["state"]
                    or classification and classification != event.get("classification")):
                continue
            matches += 1
            counts[event.get("classification") or event["state"]] += 1
            reason = event.get("reason")
            if reason:
                reason = re.sub(r"(?:lock|disk headroom): [^;]+", "resource path withheld", reason)
            events.append({**event, "reason": reason})
        events = events[-limit:]
        if not page["more"]:
            break
        page = queue.decisions(directory, unit, after=cursor, through=end, limit=1024)
    return {"unit": unit, "through": end, "gap": gap, "matched": matches, "truncated": matches > limit,
            "counts": dict(counts), "events": events}


def report(args):
    print(json.dumps(search(args.state_dir, args.unit, since=args.since, request=args.request,
                            state=args.state, classification=args.classification, limit=args.limit),
                     indent=2, sort_keys=True))
    return 0


def register(commands):
    command = commands.add_parser("trail", help="filter and summarise the retained decision log")
    command.add_argument("unit")
    command.add_argument("--since", type=int, default=0, help="Unix seconds")
    command.add_argument("--request", type=int, help="original requested_at timestamp")
    command.add_argument("--state")
    command.add_argument("--classification")
    command.add_argument("--limit", type=int, default=100, help="most recent matching transitions, up to 1000")
    command.set_defaults(coordination_handler=report)
