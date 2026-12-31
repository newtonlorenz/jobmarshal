# Planning, measuring and adopting a workload

Use the same job policy in `shadow_jobs` while the existing scheduler owns
the service. A shadow entry can never be queued. Optionally add
`"shadow_prefix": "example-"` to preview all matching active timers with
defaults. Explicit policies take precedence. Example configuration:

```json
{
  "max_parallel": 2,
  "reserve_mib": 512,
  "shadow_prefix": "example-",
  "shadow_jobs": {
    "example-export.service": {
      "lane": "database", "memory_mib": 768, "cpu_slots": 1,
      "receipt": {"path": "/srv/example/exports/*.csv", "min_bytes": 100}
    },
    "example-index.service": {
      "lane": "search", "memory_mib": 512, "max_load_per_cpu": 1.5,
      "depends_on": {"example-export.service": 3600},
      "batch": {"min": 50, "max": 500, "target_seconds": 180}
    }
  }
}
```

```sh
sudo jobmarshal check
sudo jobmarshal shadow
sudo jobmarshal shadow --record
sudo jobmarshal agent-check
```

A preview asks what could start *now* in isolation. Its nested `simultaneous`
decision shows what would happen if every candidate asked at once, using the
same ordered reservations as live dispatch. A `reserve_before` window also
protects the timer's managed target while its request waits or runs, even
after the timer rolls forward to tomorrow. It never starts a service or simulates
a successful output. Shadow candidates account for observed active work in
the proposed catalogue. Live admission is isolated from shadow jobs. Use
`block_units` or the workload's existing locks for cross-boundary exclusions.
`--record` saves one sample per minute at most, with running totals and the
last decision per service. Schedule the command at your desired frequency.
An eligible sample is neither a reservation nor evidence that a failure was
avoided. Validate representative peak and quiet periods before promotion.

## Enabling dispatch

Move individual entries to `jobs` only after confirming the workload is
idle, its trigger is controlled and its output is identifiable. Keep the
original systemd permissions, hard limits and locks. Give each service a
single starter. Use the calendar timer handoff in the README for wall-clock
schedules. For a service that repeats after completion, disable its direct
timer, configure `after_completion_seconds` and seed one request. The next
request becomes due after the dispatcher observes a terminal outcome plus
that delay. A pause holds admission, and an uncertain result needs inspection.
Never redirect a completion-relative timer to a short queue submission unit.
A managed dependency must also be managed. Cycles are rejected. Dependencies
require the latest request to have succeeded within the configured seconds.
Freshness uses the service exit clock on the same boot. A late dispatcher
poll cannot refresh old output. Missing exit evidence holds consumers until
the next proven success. Cycles involving a protected timer are rejected.
A dependency is never started implicitly. Use a receipt on its producer.

## Resource limits and feedback

- The default parallel limit is one. At higher limits, jobs sharing a lane,
  a configured lock path or a declared exclusion remain serial. Every job
  without an explicit lane uses the same default lane.
- `memory_mib` opts into a per-run reservation. The larger of this floor and
  125% of the largest of eight recent memory peaks is reserved. Running
  services reserve only the difference above their current allocation.
  A new request held for a full day can probe again at the configured floor
  if its previous peak is at least a day old. Set a realistic floor and retain
  hard service limits. This does not start a failed job automatically.
  `reserve_mib` keeps room for the rest of the host. Existing
  `min_available_mib` still gates each start. CPU slots are explicit
  reservations against logical CPUs. Load per CPU uses one-minute load.
- A batch-aware worker can consume the integer from
  `jobmarshal batch-size example-index.service` via a trusted launcher with
  access to the queue. Do not grant the workload broad sudo access. Start at
  the configured minimum. A good run within 75% of the time target increases
  the next batch by 10% (at least one). Slow or unsuccessful attempts halve
  it. The bounds always apply. No external command is rewritten.
- Agent output includes request-date UTC counters for 31 active dates. Use
  these when the recent event feed has rolled over. Count `verified` separately
  from `exit_only`, compare `requests` with expected triggers and look for
  missing submissions, coalesced requests, deferrals and outstanding work.
  New counters start on upgrade. Never infer historical coverage from a
  zero count. Removing a policy does not erase the queue.

## Optional wake after submission

For frequent eligible work, the dispatcher interval adds queue delay. On
systemd hosts supporting `OnSuccess=` and `ExecCondition=`, install the
following pair **together** from this checkout. Keep the dispatcher timer
active for retries, reconciliation and recovery. Confirm ordinary timer
operation and check the unit names first.

```sh
sudo install -D -m 644 examples/fast-wake/dispatcher.conf /etc/systemd/system/jobmarshal.service.d/wake.conf
sudo install -D -m 644 examples/fast-wake/request.conf /etc/systemd/system/jobmarshal-request@.service.d/wake.conf
sudo systemctl daemon-reload
```

A successful request unit now wakes the same dispatcher. The workload still
passes admission. Concurrent starts can coalesce. A missed wake leaves a
durable request for the next tick. CLI requests outside systemd still wait
for a tick. The condition also prevents manual starts of the dispatcher
service during a maintenance stop of its timer. An already running tick
may finish. Always drain and check the queue before changing ownership.
Keep bursts below the host's service start limits. Monitor dispatcher
failures and queue delay. To roll back, remove both wake.conf files,
reload systemd and check the next periodic tick.
