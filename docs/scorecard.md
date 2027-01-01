# Comparing scheduled outcomes

Save two [slot reports](slots.md) from independent windows and compare them locally.

```sh
jobmarshal scorecard before.json after.json
```

Each file contains one report or an array of reports. The command matches
`unit` and optional `host`. Set `host` when a service runs on several machines.
Choose comparable days and load. Set the same optional `workload` label
on both reports to identify a fixed amount or class of work. A different
label, grace period, number of slots or spacing yields `unmatched`. The
second window must start after the last scheduled time of the first.

Supply these additional measurements on each row of `slots` to evaluate
work, cost and memory. Join them by host, service and UTC slot timestamp.

- `committed` is the independently verified non-negative integer count of
  work units committed in this slot, across all attempts. Use consistent
  units. Supply the actual count even on failure. Never assume zero for
  missing evidence. A verified zero needs `work_status` set to `no_work`.
  A verified `complete` result requires positive output.
- `cost_usd` covers the entire slot, including unsuccessful attempts.
  Use zero only for known zero spend.
- `memory_full_avg60` is the maximum observed Linux full memory pressure
  percentage over the slot, from 0 to 100. Use the same sampling cadence.

Missing measurements remain unknown. A raw slot report still shows delivery
and timing results but cannot establish improvement without these guardrails.

## Reading the result

- Verified success uses **all expected slots** as the denominator, even
  when a trigger went missing. First-attempt verified counts exclude retries.
  Verified empty scans count towards receipt coverage and are reported as
  `verified_no_work`. Only verified slots with positive commits count as
  `productive_verified`. Spend per verified slot and per committed unit
  includes the cost of unsuccessful work.
- Queue wait runs from request to first start. Completion delay runs from
  nominal slot time through the recorded terminal decision, including timer
  jitter and reconciliation. Percentiles use nearest rank over measured rows.
- Compare the main process exit (`exit_delay_seconds`) with the full unit
  finish (`unit_delay_seconds`), both measured from the nominal slot. A long
  `ExecStartPost` can delay the latter even when the main command is quick.
  The scorecard reports `unit_samples`, `unit_mean_seconds` and
  `unit_p95_seconds`. When both windows omit unit timing entirely, older
  comparisons keep their verdict and the two time estimates remain null.
  Once supplied, missing or explicitly null unit delays make the comparison
  incomplete. Neither the main exit nor the observation substitutes for them.
- A gap, outstanding request, uncertain effect, exit-only result or missing
  measurement yields `incomplete`. On incomplete windows, `regressions`
  lists differences in available observations only. Investigate gaps before
  treating those differences as real changes.
- Less committed work, fewer productive slots, a lower verified rate or
  first-attempt count, more failed, missed, late,
  cancelled, deferred or coalesced work, more retries, higher mean or p95
  queue wait, main exit delay, full unit delay or completion delay, higher median queue
  wait, higher spend, unit cost or peak pressure
  yields `regression` on complete windows. There is no tolerance for an
  increase. Review the underlying cases before any rollback.
- `observed_gain` requires both a higher verified rate and more productive
  verified slots, with no detected regression. It cannot establish causation. Repeat on one matched window
  before widening a trial. Otherwise the verdict is `unchanged`.

The CLI exits zero after producing a comparison, including for regressions.
Read each job's verdict. There is no automatic replay, policy update or
network access.
