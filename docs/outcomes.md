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
top-level string, boolean or integer matches. Receipt contents stay local
and are never copied to the report.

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
