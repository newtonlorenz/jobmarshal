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
| `memory_unreserved`, `memory_over_reserved` | Five or more measured peaks disagree with `memory_mib`. |
| `move_schedule` | At least half of a calendar job's runs wait a minute or more, for a similar time. |
| `contention` | Waits are long but irregular, or the job is not on a calendar. |
| `parallel_limit` | Most slow runs waited for a free slot. |
| `unproven_output` | The job succeeds on its exit code alone. |
| `adopt_trial` | A policy trial helped and its values are ready for the installed policy. |

A recommendation needs at least five results, except for repeated failures.
Agents also receive them from `agent-check`, under `recommendations`. They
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
- a mean wait, p95 wait or mean runtime over 25% plus five seconds worse
- no measured improvement, missing timings, or too few runs in 14 days

A trial that helped stays active until you copy its values into the policy.
It then closes as `adopted`. Editing one of those settings to another value
cancels it. Only `priority`, `memory_mib`, `cpu_slots`, `max_load_per_cpu`,
`max_memory_full_avg60`, `min_available_mib`, `retry_delay_seconds`,
`cooldown_seconds` and `batch` can change. Receipts, locks, exclusions, retry
codes and replay rules cannot. A damaged trial file means the installed policy.

Ten runs show a clear effect, not a small one. Compare equal weekdays and load
with a [scorecard](scorecard.md) before drawing a wider conclusion.

## Adapt the parallel limit

```json
{"max_parallel": 8, "adaptive_parallel": {"min": 2, "max_memory_full_avg60": 5}}
```

The limit starts at `min`. It rises by one, at most every five minutes, when
a job was held by the limit alone and memory pressure is below half the
threshold. It halves above the threshold or after a memory kill. It never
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
