# Service history and delivery checks

`inventory` reads the last 24 hours of PID 1 lifecycle metadata from the
system journal. This works for scheduled services and running daemons before
they join the queue. The dispatcher can work without journal access. No
application output, commands, environment variables or journal message text
are requested. The inventory includes only names already discovered on the
host and their timer targets.

- `incidents` groups manager failures by unit and result, including failures
  followed by a later successful activation. `last_at` is Unix time in seconds.
  `guidance` suggests what to check. A timeout alone cannot identify its cause.
- `activity` counts manager failure records and completed start jobs by unit.
  An activation can mean a daemon started, a oneshot exited with an accepted
  code, or a request entered the queue. Check workload receipts separately.
  Failed start jobs can also emit a service failure, so only the latter counts.
- `journal` reports the requested window, oldest sampled record, row count,
  invalid rows, unavailable streams and truncation. Counts are lower bounds.
  Even `sampled` coverage cannot guarantee full retention. `partial` signals
  missing evidence, and `unknown` means no usable records. Separate queries
  cap failures at 4,096 and activations at 20,480 with five seconds each.
  For up to 512 discovered unit names, including timer targets, the journal
  filters at source. Managed jobs, their request units and the dispatcher
  have a separate allowance from other services. Larger inventories share
  one allowance per event type to bound the command size. See `journal.scoped`.
  A truncated or failed query still marks coverage incomplete.
  For an otherwise usable sample, a two-second query checks for one PID 1
  record at or before the window start. An observed `boundary` includes
  `boundary_at` but cannot rule out gaps inside the day. A missing record
  or unavailable query makes coverage partial. Already incomplete or empty
  samples skip the check and report `unchecked`.

Agent checks flag a still-failed, repeatedly failing scheduled or shadow
service. A daemon can be running between crashes. `recent_automatic_restarts`
flags a running or auto-restarting service with restart policy enabled,
at least two automatic restarts and at least three observed failures in
the last day, the latest within five minutes. The count is observed failures,
not a count of restarts. A recent recovery can also meet this threshold.
Check the first failure and sustained progress before acting. Historical
incidents remain available after the warning expires. For managed
jobs, the check also flags timer or completion-relative deadlines more than
five minutes overdue and triggers with no corresponding queue entry. The latter requires a previous
managed completion or fresh request-unit evidence, since timer history can
predate the change of target. Running, paused, queued, retrying and uncertain
work suppresses these delivery warnings. Check clock changes, timer accuracy,
the request unit and the actual workload before intervening. The checks are
read-only and never submit a replacement.

## Decision history

The queue is the authority for dispatch. Each service retains 32 recent
changes in the queue. On a subsequent queue update the host checkpoints
committed events in batches of at least 24 to private compressed segments
under the same state directory. Overlap is deduplicated by sequence. An
unavailable archive never authorises or prevents a start. A failure to
persist the queue itself still prevents dispatch.

```sh
sudo jobmarshal decisions example-backup.service --limit 200
sudo jobmarshal decisions example-backup.service --after 200 --through 735
```

For the next page, set `--after` to the last sequence returned and keep
`--through` and the response's `log_id` fixed until `more` is false.
Use the actual cursor, including across gaps. The page size is 1–1,024.
A true `gap` means some requested transitions are missing. A new log ID
indicates a different stream. An empty log ID is possible before the
first batch. The log cannot restore events lost before upgrade.

The archive holds scheduler metadata including unit, timestamps, state,
attempt, hold reason, retry time and available completion evidence. Reasons
can include local paths. Restrict access to the state directory. The log
does not copy process output or environment, identify individual human
operators or replace the system journal. Coalesced submissions contribute
to daily counters without generating duplicate state changes.

Each service has up to 192 segments of 256 events and 4 MiB compressed.
The oldest segments go first. Segments expire 30 days after their last
write. Reads skip expired segments. Cleanup runs on a checkpoint or the
next queue update after a day, including for idle jobs. The live 32 remain
available independently. Archive writes reserve 16 MiB free. A write error
raises `decision_log_unavailable`. Check space and permissions before
intervening. The next update retries. A corrupt segment can be rebuilt
from the surviving tail, with any earlier gap reported.

With 0.7 or later on both ends, `agent-check --history DIR` automatically
requests missing pages up to its inventory snapshot, even over SSH. It
spends up to one minute starting catch-up reads, plus any final in-flight
request. A failed transfer preserves the last good cursor and live advice,
reports `decision_history_unavailable` and exits 1. Check `gap_at` and
coverage before treating a cohort as complete. A replaced queue requires
a new operator history after checking the cause.


## Daemon cycles

Use `agent-check --watch reader.service --history DIR` to compare process
observations. For running services with `Restart=always` or `on-success` and
a restart counter, inventory also reads up to 1,025 recent PID 1 records
scoped to those services. The optional query times out after five seconds
and is skipped above 128 candidates.

A single counter increment can be reported as `clean_restart` only when
the prior invocation deactivated successfully, the current invocation
started afterwards and both identities match the observations. Partial
coverage, missing evidence, intervening failures and multiple restarts
keep the restart warning. A clean cycle resets the stability period.
Check application progress and outputs independently.


## Merged submissions

A decision with `coalesced: true` records a submission that joined existing
work. Its `at` is the submission time. Its state, request time and attempt
belong to the original work. Count the submission once by sequence and
never treat it as another dispatch. First-attempt events retain the owner's
dispatch time in `first_start`. After a gap, the agent leaves the wait unknown
if neither the events nor the live snapshot establish that time. Bursts consume log capacity faster.
Use `jobmarshal trail export.service --classification coalesced` to inspect
merged requests. Check for log gaps before assigning scheduled outcomes.

## GitHub Actions failures

```sh
jobmarshal github OWNER/REPO --limit 50 --runner-details 50 --failure-logs 10
```

The optional `--failure-logs` flag reads up to the requested number of
failed jobs from the current attempts using the local GitHub CLI. Earlier
failed attempts remain visible in `earlier_failed_attempts` and count towards
runner time. Cancelled workflows are excluded from failure grouping.

JobMarshal reads up to 2 MiB per log with a 15-second deadline. It recognises
Python unittest and pytest failures and groups them by workflow, job, test,
error class and a digest of the normalised error message. Compare the listed
run IDs and attempts to confirm a shared cause. Test identifiers remain in
the report. Raw messages, tracebacks and test parameters are discarded.
Check `failure_logs` for unavailable, truncated and unrecognised samples.
A missing group cannot prove that a test passed.
