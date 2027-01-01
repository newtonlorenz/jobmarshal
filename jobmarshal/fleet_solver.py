"""Plan one concurrent wave of already eligible services. No host access."""

from dataclasses import dataclass
from heapq import nlargest


BEAM_WIDTH = 32


@dataclass(frozen=True)
class _Budget:
    slots: int
    available_mib: int
    reserve_mib: int
    cpu_slots: int
    units: frozenset = frozenset()
    blocked: frozenset = frozenset()

    def place(self, unit, candidate):
        if (self.slots <= 0 or self.cpu_slots < candidate["cpu_slots"]
                or unit in self.blocked or not self.units.isdisjoint(candidate["conflicts"])):
            return None
        memory = candidate["memory_mib"]
        # Even if this job starts last, its own demand has not been spent yet.
        # Save the extra headroom it needs against every subsequent placement.
        reserve = max(self.reserve_mib, candidate["min_available_mib"] - memory)
        if self.available_mib - memory < reserve:
            return None
        return _Budget(self.slots - 1, self.available_mib - memory, reserve,
                       self.cpu_slots - candidate["cpu_slots"], self.units | {unit},
                       self.blocked.union(candidate["conflicts"]))


def _summary(requests, mapping):
    tiers = {}
    met = deadlines = late = longest = total = transfer = 0
    score = 0.0
    for request in requests:
        priority = request["priority"]
        tier = tiers.setdefault(priority, [0, 0])
        deadline = request["deadline_seconds"]
        deadlines += deadline is not None
        if request["unit"] not in mapping:
            continue
        candidate = request["candidates"][mapping[request["unit"]]]
        elapsed = candidate["seconds"] + candidate["transfer_seconds"]
        tier[0] += 1
        if deadline is not None:
            tier[1] += elapsed <= deadline
            met += elapsed <= deadline
            late += max(0, elapsed - deadline)
        longest = max(longest, elapsed)
        total += elapsed
        transfer += candidate["transfer_seconds"]
        score += candidate["score"]
    # Prefer coverage before speed. A dropped job cannot improve its tier.
    coverage = [tiers[p] for p in sorted(tiers, reverse=True)]
    # For equal coverage and on-time counts, retain earlier requests before
    # comparing speed. Otherwise long and already-late jobs can lose every wave.
    membership = [request["unit"] in mapping for request in requests]
    rank = (coverage, membership, -late, -longest, -total, score)
    return rank, {"placed": len(mapping), "held": len(requests) - len(mapping),
                  "deadlines_met": met, "deadlines_missed": deadlines - met, "late_seconds": late,
                  "makespan_seconds": longest if mapping else None, "total_seconds": total,
                  "transfer_seconds": transfer, "score": round(score, 8)}


def metrics(requests, mapping):
    """Forecast assigned work only. A held request with a deadline has no on-time placement."""
    return _summary(requests, mapping)[1]


def _placements(request, mapping, budgets, candidates):
    unit = request["unit"]
    for host in candidates:
        if host not in budgets:
            continue
        remaining = budgets[host].place(unit, request["candidates"][host])
        if remaining is not None:
            yield {**mapping, unit: host}, {**budgets, host: remaining}


def solve(requests, capacities):
    """Return a bounded search result and an input-order, highest-score-first baseline."""
    budgets = {host: _Budget(row["slots"], row["available_mib"], row["reserve_mib"], row["cpu_slots"])
               for host, row in capacities.items() if not row.get("held")}
    greedy, free = {}, budgets
    for request in requests:
        candidates = request["candidates"]
        ranked = sorted(candidates, key=lambda host: (-candidates[host]["score"], host))
        greedy, free = next(_placements(request, greedy, free, ranked), (greedy, free))

    # Visit constrained jobs first within a tier. Stable ties use unit and host
    # names, never the order in which inventories arrived.
    def order(request):
        deadline = request["deadline_seconds"]
        return (-request["priority"], len(request["candidates"]),
                deadline if deadline is not None else float("inf"), request["unit"])

    beam = [({}, budgets)]
    seen = set()
    for request in sorted(requests, key=order):
        hosts = sorted(request["candidates"])
        options = []
        for mapping, free in beam:
            options.extend(_placements(request, mapping, free, hosts))
            options.append((mapping, free))  # Leaving room can unblock multiple peers.
        seen.add(request["unit"])
        considered = [r for r in requests if r["unit"] in seen]
        beam = nlargest(BEAM_WIDTH, options, key=lambda option: _summary(considered, option[0])[0])

    chosen = beam[0][0]
    if _summary(requests, greedy)[0] > _summary(requests, chosen)[0]:
        chosen = greedy.copy()
    return chosen, greedy
