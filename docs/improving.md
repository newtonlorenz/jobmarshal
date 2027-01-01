# Improve scheduling from past runs

Each managed service keeps its last 60 finished requests in the queue file.
They record the outcome, first wait, runtime, memory peak and what held the
job back. Three commands use them. None of them starts or replays work.

## Recommendations

```sh
sudo jobmarshal advise
```

| Kind | Shown when |
|---|---|
| `recurring_failure` | The same cause ended at least two recent requests. |
| `freshness_risk` | At the earliest possible start, a queued job could run out of time to refresh its output. |
| `memory_unreserved`, `memory_over_reserved` | Five or more measured peaks disagree with `memory_mib`, with no memory kills in the sample. |
| `move_schedule` | A repeated conflict dominates similar calendar waits and the job has no freshness target. |
| `contention` | Frequent long waits need investigation before a schedule change. |
| `parallel_limit`, `resource_pressure` | A slot or resource check accounts for most of the delay on slow runs. |
| `long_wait` | A single wait reaches the queue limit, or ten minutes without a limit. |
| `unproven_output` | The job succeeds on its exit code alone. |
| `adopt_trial` | A policy trial helped and its values are ready for the installed policy. |

For recurring delays, at least half of five or more measured waits must
reach a minute. A blocker must account for over half the seconds on those
slow runs, including unattributed time in the total. If only older records
exist, the adviser uses a majority of slow runs instead. Check the actual
hold before acting. A resource reading can be missing or over its limit.

Agents receive recommendations from `agent-check`, under `recommendations`. They
are not issues and do not change its exit code.

## Try one change and undo it unless it helps

```sh
sudo jobmarshal trial start export.service --set memory_mib=700 --reason "match observed peaks"
sudo jobmarshal trial list
sudo jobmarshal trial stop export.service
```

A trial overlays the installed policy from the state directory. It compares
the next ten finished requests with ten earlier ones under the installed policy
(`--min-runs`). A request that ran under an earlier trial, or partly under each
policy, counts for neither side. Any of these ends the trial and restores the installed values:

- a memory kill, or two more unsuccessful requests than the earlier window
- fewer successful, verified or first-attempt requests
- fewer productive receipts or fewer committed items across the window
- more retries, merged submissions, queue deadline misses or freshness misses
- a worst freshness breach over five seconds longer, or peak memory up by more than 25%
- a mean, p95 or maximum wait, or mean runtime, over 25% plus five seconds worse
- missing timings, incomplete measurements or too few runs in 14 days

To win, the change must also improve a success count, reduce retries or
missed or merged turns, or reduce mean wait, p95 wait or mean runtime by
more than both 10% and one second. A larger input batch alone proves little.

Compare `baseline` and `result` in `trial list`. Each verified run measures
how late the previous proof was when the dispatcher verified its replacement.
The first proof has no prior interval. Optional measures absent on both sides
stay unknown. A partial window or a measure available on just one side cannot
establish an improvement. After upgrading, collect a full baseline first.
Batch trials need committed counts from [work receipts](outcomes.md).
Boost trials need measured freshness on both sides.

A winning trial stays in effect until adoption or a manual stop. A later
memory kill also withdraws the overlay. Copying trial values into the
installed policy closes it as `adopted`. Changing another setting on the
same job cancels a new trial. Tunable settings are `priority`, `freshness_boost`,
`memory_mib`, `cpu_slots`, `max_load_per_cpu`, `max_memory_full_avg60`,
`min_available_mib`, `retry_delay_seconds`, `cooldown_seconds` and `batch`.
Receipt checks, locks, exclusions, retry codes and replay rules stay fixed.

Review the [scorecard](scorecard.md) for competing jobs before adoption.
Two windows for one service cannot establish equal input demand, costs,
missed calendar triggers that never reached the queue or effects on other hosts.

## Adapt the parallel limit

```json
{"max_parallel": 8, "adaptive_parallel": {"min": 2, "max_memory_full_avg60": 5}}
```

The limit starts at `min`. It rises by one, at most every five minutes, when
a job was held by the limit alone and every configured pressure reading is
at most half its threshold. You can also set `max_io_full_avg60` and
`max_cpu_some_avg60` alongside the required memory threshold. Use positive
percentages up to 100. A missing reading prevents growth. The limit halves
above any configured threshold or after a memory kill. It never
leaves the range between `min` and `max_parallel`. Lanes, locks and
reservations still apply. Running jobs are never stopped to meet a lower limit.

## Inspect an incident

```sh
sudo jobmarshal incident export.service
```

One report holds the current failure streak and its start, the last success,
usual timings, recent decisions, policy trials and the next safe steps. Steps
respect the job's replay rule. A job with external effects is always sent for
reconciliation, never for a retry.

## Let repeatable jobs recover by themselves

A reboot or a missing output leaves an attempt `uncertain`. By default every
later request then waits for a person. For a job that is safe to repeat, set
`"supersede_uncertain": true`. The uncertain attempt stays in the history and
the next scheduled request runs normally. It never starts while the service is
still active, and it does not add an early retry. A request that joined an
attempt which left no record, as after a reboot, runs once after it. It is rejected with
`replay_safe: false`. Count `superseded_uncertain` in the daily totals.

## Output age and exceptional waits

Set a job's `freshness_seconds` to the oldest acceptable verified output in
seconds. Zero disables the alert. Configure a receipt so there is proof.
The monitoring hook reports `output_age_seconds` and `overdue_seconds`.
An unknown or future timestamp raises `output_age_unknown`. A stale result
raises `stale_output`. Neither changes admission or triggers a retry.

For a queued or retrying job, `agent-check` also shows a `freshness` forecast
once at least three of the last eight requests have verified runtimes.
JobMarshal allows the longest such full service duration plus 25%, rounded up.
It subtracts this budget and remaining retry backoff from the time until
the previous output expires. Zero or negative `slack_seconds` prompts an
advisory. It cannot predict how long a lock or pressure check will hold.
Paused work, unknown proof and insufficient history get no forecast.

For example, a sync has 60 seconds of freshness left. A 50-second run gets
a 63-second budget, leaving three seconds less than required. To give it a
chance at the next free slot, try the following after checking its history.

```sh
sudo jobmarshal trial start sync.service --set freshness_boost=15 --reason "protect sync freshness"
```

The boost defaults to zero. A positive value (1–100) requires a receipt and
a positive `freshness_seconds`. It applies only when slack runs out. Base
priority plus boost is capped at 100 before normal queue ageing. The
simultaneous shadow forecast shows the resulting priority. No job is
pre-empted and all existing admission checks still apply.

After a minute of waiting the latest hold sample includes available memory,
60-second stall percentages, load, up to eight busy units seen by the
dispatcher and paging rates when two observations on the same boot allow
a comparison. Activity alongside a hold does not prove its cause.
The first observed blocker receives each interval in `wait_by_reason`.
The adviser highlights a long outlier even when most starts are immediate
and calls out repeated verified empty runs taking at least five minutes in total.
