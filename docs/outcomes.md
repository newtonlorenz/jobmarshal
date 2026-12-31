# Verify job outcomes

An exit code alone may hide a lock deferral or a run that did no work.
Configure the service's own output as a receipt. Here is a policy for an
idempotent exporter that writes a completion marker, reports contention
with exit 75 and temporary network failures with exit 81.

```json
{
  "jobs": {
    "export.service": {
      "receipt": {
        "path": "/var/lib/export/complete.json",
        "json_equals": {"status": "complete", "validated": true}
      },
      "deferred_exit_codes": [75],
      "retry_exit_codes": [81],
      "max_attempts": 3,
      "retry_delay_seconds": 30,
      "failure_threshold": 3,
      "cooldown_seconds": 900
    }
  }
}
```

Use a dedicated local directory with trusted owners and a single producer.
Write the marker atomically after validating or committing the actual work.
The dispatcher must be able to inspect it from inside its systemd sandbox.
Keep secrets out of the marker and policy. A receipt proves only the checks
the producer implements.

For a new archive each run, use a file pattern instead.

```json
{"path": "/var/lib/export/archive-*.dump", "min_bytes": 4096}
```

Only the final filename can contain wildcards. Use a pattern excluding
unfinished files. The newest regular file must be at least `min_bytes`
(default 1), have a newer modification time than the pre-dispatch baseline
and fall within this attempt's time window. Symlinks and special files
cannot supply evidence. File checks use metadata only. For a wildcard,
limit the directory to 10,000 entries or use a fixed marker path.
`json_equals` opts into reading a JSON object up to 64 KiB with exact
top-level string, boolean or integer matches. The raw document stays local. Only the checked status and scheduling
consequences of a retry hint are exposed for the optional contract.

## Bind a result to the attempt

For a producer you control, use a versioned receipt. For example, a sender
whose delivery cannot safely be repeated can use this job policy.

```json
{
  "replay_safe": false,
  "receipt": {"path": "/var/lib/sender/result.json", "contract": "jobmarshal/v1"}
}
```

The service writes a new JSON object atomically after committing its work.
Use its exact systemd unit name, read `/proc/sys/kernel/random/boot_id`
and obtain the main process start in microseconds with
`systemctl show --value --property=ExecMainStartTimestampMonotonic sender.service`.
Use a single main process per service invocation. These three values
identify the attempt without giving the producer queue access.

```json
{
  "schema": "jobmarshal/v1",
  "unit": "sender.service",
  "boot_id": "example-boot-id",
  "started_us": 42000000,
  "status": "complete",
  "selected": 8,
  "committed": 8,
  "failed": 0,
  "input_cursor": 150,
  "committed_cursor": 150
}
```

Counts and cursors must be non-negative integers. The input cursor is the
selected high-water mark. The committed cursor must reach that exact mark,
every selected item must be committed and none may have failed. A batch
with no items must instead set `status` to `no_work`, give a non-blank
`reason`, report all counts as zero and include matching cursors.
Inspect `last_run.work_status` to distinguish verified empty scans.
A partial result, stale identity or missing proof on exit zero is uncertain.
The producer remains responsible for transaction integrity, deduplication
and reconciliation against delivery records.

With `replay_safe: false`, a versioned receipt is mandatory and the policy
must use one attempt with no retry or deferred codes. A non-zero exit,
timeout or signal also leaves the request uncertain. Future timer requests
cannot automatically replay it. Check the provider's records before
explicitly resolving it. The default retains the existing retry policy.
A job that is safe to repeat can instead [recover at its next request](improving.md#let-repeatable-jobs-recover-by-themselves).

For replay-safe jobs opting into this contract and retry exit codes,
a retryable exit requires a fresh receipt with the same four identity
fields, `"status": "retry"`, `"no_effect": true` and an integer
`retry_after_seconds` from 1 to 86,400. Omit committed counts and cursors.
Any `json_equals` checks must pass on both success and retry documents.
Wait for the longer of exponential backoff and this hint. The hint also
protects the next request if attempts run out. An invalid or excessive
hint requires investigation rather than an early retry.

## Interpreting decisions

- **Verified** means exit zero with a fresh, matching receipt. Without
  a configured receipt the same exit is labelled `exit_only`.
- **Uncertain** means the required proof was unavailable. Inspect the
  journal and the output. Use `resolve` only after deciding a new
  attempt is safe. A later timer cannot automatically replay the task.
- **Deferred** closes this request without claiming success or spending
  another attempt. The next normal request can run. This works even if
  systemd treats the designated exit as successful via `SuccessExitStatus`.
- **Retry wait** applies only to declared application exits with a systemd
  result of `exit-code`. Each delay doubles up to one day. Limit retries
  to idempotent jobs. Signals, timeouts and memory kills require inspection.
- **Failed** records a final unsuccessful run. A positive
  `failure_threshold` holds subsequent requests for `cooldown_seconds`
  (default 900) once the streak reaches that threshold. A successful
  run resets the streak. Automatic cooldown is disabled by default.

Read `last_run.verification` and `last_run.classification` alongside the
systemd result. A policy change during a run can invalidate its evidence.
Drain dispatched work before changing receipts or exit mappings.
