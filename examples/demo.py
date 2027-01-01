"""Offline demo. From the repository root, run python3 -m examples.demo."""

import argparse

from jobmarshal import ci_plan, queue


def jobs(available_mib):
    config = queue.policy({
        "max_parallel": 3,
        "reserve_mib": 512,
        "jobs": {
            "import.service": {"priority": 90, "lane": "database", "memory_mib": 1024},
            "backup.service": {"priority": 60, "lane": "database", "memory_mib": 512},
            "index.service": {"priority": 40, "lane": "search", "memory_mib": 768},
        },
    })
    unit = {"ActiveState": "inactive", "LoadState": "loaded", "Type": "oneshot",
            "Restart": "no", "RemainAfterExit": "no"}
    units = dict.fromkeys(config["jobs"], unit)
    resources = {"available_mib": available_mib, "memory_full_avg60": 0}
    return queue.admission_order(config, {}, units, resources, {}, now=100, simultaneous=True)


def tests(runners):
    # All four tasks have the same priority. Only the order and placement change.
    return ci_plan.plan({
        "tasks": [{"id": name, "seconds": seconds} for name, seconds in
                  (("api", 50), ("lint", 10), ("ui", 40), ("unit", 20))],
        "runners": [{"id": name, "slots": 1, "available_mib": 2048, "checked_at": 100}
                    for name in ("east", "west", "north", "south")[:runners]],
    }, now=100)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--memory-mib", type=int, default=3072,
                        metavar="MiB", help="available memory on the example server (1 to 65536)")
    parser.add_argument("--runners", type=int, choices=range(1, 5), default=2)
    args = parser.parse_args()
    if not 1 <= args.memory_mib <= 65536:
        parser.error("use 1 to 65536 MiB")
    print(f"Simulated host  /  {args.memory_mib} MiB available, 512 MiB reserved")
    for name, choice in jobs(args.memory_mib):
        print(f"  {name:<16} {choice['decision']:<9} {', '.join(choice['reasons'])}".rstrip())

    plan = tests(args.runners)
    print(f"\nCI forecast  /  {args.runners} single-slot {'runner' if args.runners == 1 else 'runners'}")
    for runner in plan["runners"]:
        tasks = [f"{item['id']} {item['seconds']:g}s" for item in plan["assignments"]
                 if item["runner"] == runner["id"]]
        print(f"  {runner['id']:<6} {' + '.join(tasks)}")
    print(f"  Round-robin {plan['baseline_seconds']:g}s  /  JobMarshal {plan['estimated_seconds']:g}s")


if __name__ == "__main__":
    main()
