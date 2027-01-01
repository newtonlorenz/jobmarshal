# Account for scheduled work

On Linux, use the system manager's installed calendar rules for a window
where those rules were unchanged. Both bounds are Unix seconds. Include
the start and exclude the end.

```sh
jobmarshal calendar --timer export.timer --since 1704067200 --before 1704153600 > expected.json
```

For a historical rule use `--on-calendar '04:00 Europe/Berlin'` instead of
`--timer`. Repeat it to merge rules. JobMarshal uses the host's
`systemd-analyze calendar` and timezone database, unions coincident slots
and refuses relative or mixed timers, fractional seconds and oversized
expansions. Nominal slots exclude random delays, accuracy slack and outage
catch-up. Check the original trigger records before classifying a miss.
A changed schedule requires separate windows. An empty array means no
opportunity was due, so skip the comparison.

Run this read-only check on the queue host. Supply an increasing JSON array
of expected Unix timestamps in whole UTC seconds, one per scheduled
opportunity. Expand the actual schedule first, including its timezone,
clock changes, outage and catch-up rules. Preserve the original calendar
mark when the scheduler adds jitter.

```sh
printf '%s\n' '[1800000000,1800000300,1800000600]' > expected.json
jobmarshal slots export.service --expected expected.json --grace-seconds 30 \
  --submissions receipts.json
```

Use independent scheduler evidence for each slot, for example:

```json
[
  {"unit":"export.service","slot":1800000000,"status":"submitted","requested_at":1800000012},
  {"unit":"export.service","slot":1800000300,"status":"coalesced"},
  {"unit":"export.service","slot":1800000600,"status":"missing"}
]
```

A submitted receipt identifies the queue request's exact `requested_at`.
Supply `coalesced`, `missing`, `cancelled`, `paused` or `deferred` only with
evidence for that slot. A daily count alone cannot identify which trigger
was merged. A receipt can include measured `cost_usd` and
`memory_full_avg60` (0–100) for the scorecard. Omit unknown measurements.

For a service with one schedule and no manual starts or submissions crossing
into the next slot, substitute `--exclusive` for
`--submissions receipts.json`. This attributes each queue request to its
preceding calendar mark. For a historical interval, use `--before 1800000900`
to exclude later requests. Completions after that boundary still count.
Only use this mode with evidence the service was managed throughout.

Hosts recording `coalesced: true` preserve each merged submission at its own
event time. In exclusive mode the slot reports `coalesced_at` and
`owner_requested_at`. Only the original request can earn a verified result.
Multiple submissions in one slot are ambiguous and count as unknown. Hosts
through 0.9.0 recorded only daily merge totals. For those windows, require
independent trigger receipts whenever merges were possible.

A late submission arrived strictly after the grace period. First wait
starts at queue submission. Completion delay ends when the dispatcher
records the outcome. `exit_delay_seconds` ends at the main process exit
(`completed_at`). When systemd also reports the unit becoming inactive,
`unit_delay_seconds` ends at that transition (`unit_completed_at`), including
post-start checks. `observation_lag_seconds` measures the time from the unit
finishing to the dispatcher recording the result. It uses main exit instead
if the unit timestamp is unavailable or inconsistent. Without a valid main
exit all three delays are omitted. Boot-clock readings are projected onto
whole Unix seconds, bounded below by the dispatch time. Scorecards report exit sample count,
mean and p95 separately and withhold gains when exit evidence is incomplete.
Retries stay with their original request. Only
`verified` counts towards verified output, never a successful exit alone.
Future slots and unobserved slots within grace are excluded from
`verified_fraction`. Unknown, coalesced and unresolved slots stay in its
denominator. Inspect `coverage_partial` before comparing periods.

The command reads retained decisions through a fixed sequence. A gap
inside the window, an ambiguous request or an absent receipt leaves
unproven work unknown. A service with no queue record cannot be inspected.
Exit zero indicates a report was produced, not that every job succeeded.
Never replay a job on the basis of missing evidence alone.

## Reading workload totals

A verified `jobmarshal/v1` receipt increments `complete` or `no_work` in
the queue's `daily` and `totals` counters and adds the work count to
`committed`. A successful file check can count as verified without
providing any work count. Missing work counters on older records are
unknown. `last_verified_at` keeps the last verified main exit across
new requests and failures when the exit time is available.

The recent request records include `wait_by_reason` when the dispatcher
observed a hold before first launch. Each interval is attributed to the
first reason at the earlier check, with up to eight distinct categories.
Unobserved time before the first check and retry delays are excluded.
