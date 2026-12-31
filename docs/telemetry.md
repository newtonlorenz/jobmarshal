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
