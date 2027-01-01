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

A preview asks what could start now with the proposed catalogue active.
For an explicit `shadow_jobs` entry, `single_handover` instead models moving
just that service into the managed catalogue. It places one hypothetical
request alongside the current queue, including older work, priority, locks
and resource reservations. A dependency still in shadow blocks that move.
External services count through observed resources, locks and explicit
`block_units`. Prefix-only discovery does not supply a reviewed policy. The nested `simultaneous`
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

## Guard background work under pressure

Begin in shadow mode. For example, a disk-heavy job might use these limits
after measuring the host through busy periods.

```json
{"max_io_full_avg60": 15, "max_cpu_some_avg60": 35, "max_load_per_cpu": 1.5}
```

Linux pressure stall information (PSI) measures time lost waiting for a
resource. The I/O and memory `full` readings track when all non-idle tasks
were stalled. CPU `some` tracks when at least one runnable task was waiting
for CPU time. Each threshold uses a 60-second average in percent, from 0 to
100. Missing readings hold only jobs that require them. Check for PSI support
before adopting a threshold. The separate load gate uses one-minute load
divided by the CPU count.

`min_swap_free_mib` sets a swap headroom floor. Leave it at zero (off) on
swapless systems. The inventory includes `swap_free_mib` and cumulative
`swap_in_pages` and `swap_out_pages` since boot. Compare counter differences
over a known interval on the same boot to assess paging activity. Swap
space never adds to the physical memory budget.

## Enabling dispatch

Move individual entries to `jobs` only after confirming the workload is
idle, its trigger is controlled and its output is identifiable. Keep the
original systemd permissions, hard limits and locks. Give each service a
single starter. Use the [calendar timer handoff](operator-guide.md#linux-dispatcher) for wall-clock
schedules. For a service that repeats after completion, disable its direct
timer, configure `after_completion_seconds` and seed one request. The next
request becomes due after the dispatcher observes a terminal outcome plus
that delay. Set `use_exit_clock: true` to start the delay when the unit
becomes inactive on the same boot. Older managers without this transition
use the main process exit. Missing exit evidence or a different boot falls
back to the observation time. Keep native timers for calendar jitter,
timezone changes or specific catch-up rules. A pause holds admission, and an uncertain result needs inspection.
Never redirect a completion-relative timer to a short queue submission unit.

The scheduler learns `duration_seconds` from the full unit lifetime when
available, including preparation and post-start checks. Missing unit finish
evidence falls back to the main process duration (`main_duration_seconds`).
Without a valid main exit no duration is learned. Dependency freshness
always uses main exit, so a long check cannot refresh an older output.

For start-relative work set `after_start_seconds` instead. On the same boot,
the interval runs from the actual systemd start of the final attempt on the
monotonic clock. If the run lasts longer than the interval, only one new
request becomes due on a subsequent tick after reconciliation. Across boots
or without reliable start evidence the scheduler waits from the observed
finish, unless an explicit initial delay replaces that fallback.

Either recurrence may be seeded automatically. Set `boot_delay_seconds`
to count from host boot, or `first_delay_seconds` to count from the first
dispatcher observation on each boot. Zero means immediately. Omit both to
require an initial request. The seed survives dispatcher restarts. A new
boot never replaces queued, running, retrying or uncertain work. Pausing
blocks dispatch but retains a due request. For example, after disabling
the direct timer, this policy waits 30 seconds from first observation, then
repeats at most once per minute from the actual start.

```json
{"jobs":{"example-index.service":{"first_delay_seconds":30,"after_start_seconds":60,
                                  "max_queue_seconds":120,"late_policy":"hold"}}}
```

A positive `max_queue_seconds` measures wall-clock delay from the actual
request to first dispatch, including paused time. Retries have their own
backoff. A miss records `queue_deadline_at` and increments the request
day's `queue_deadline_misses` once. The default `late_policy` of `run`
keeps ordinary admission checks. With `hold`, the pending request stays
blocked even across clock corrections and duplicate submissions. Inspect
the work before changing the policy to `run` to release it. Leave the
deadline at zero for no limit.

Set `"guaranteed": true` on short, time-critical work. It ignores the parallel
limit, the shared memory reserve and the CPU slot limit, so queued or running
background jobs cannot delay it. Its own `min_available_mib`, pressure and load
thresholds still apply, as do its lane, locks and conflicts. Other jobs still
count what it uses. Priority alone orders the queue and never frees a slot.

A managed dependency must also be managed. Cycles are rejected. Dependencies
require the latest request to have succeeded within the configured seconds.
Freshness uses the service exit clock on the same boot. A late dispatcher
poll cannot refresh old output. Missing exit evidence holds consumers until
the next proven success. Cycles involving a protected timer are rejected.
A dependency is never started implicitly. Use a receipt on its producer.

## Waiting for a result from another host

Set `upstream_receipt` on a consumer to require a specific verified result
and bound producer lag. Both previews and dispatch read the same local file.

```json
{"upstream_receipt":{"path":"/srv/mirrors/export.json","producer":"export.service",
                     "result_id":"release-42","max_age_seconds":900,"max_lag_seconds":60}}
```

Have a trusted local process verify the producer's output and atomically
replace the mirror with exactly these fields. Use UTC Unix seconds and keep
both clocks synchronised.

```json
{"schema":"jobmarshal/upstream-v1","status":"verified","producer":"export.service",
 "result_id":"release-42","completed_at":1780000000,"observed_at":1780000030,"lag_seconds":8}
```

At admission, the result must have completed within `max_age_seconds`.
JobMarshal adds elapsed time since the pressure sample (`observed_at`)
to its reported `lag_seconds`. In this example the gate closes 53 seconds
after sampling unless the mirror is refreshed. An observation before
completion, future timestamp, missing file, symlink, invalid JSON, file over
64 KiB or mismatched identity holds the request. IDs match literally and
may contain ASCII letters, digits and `._@:-` up to 160 characters.

Use a canonical path on local storage with trusted, protected parent
directories. JobMarshal makes no network calls to obtain or authenticate
the result. The mirror writer owns that verification and must preserve
the original completion and observation times. This is a point-in-time
admission check. It neither reserves remote resources nor consumes an ID.
Pin a new ID when the consumer needs a different release.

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
systemd hosts supporting `ExecStartPost=` and `ExecCondition=`, install the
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
