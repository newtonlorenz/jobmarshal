# Jobharbour

Jobharbour queues Linux batch jobs that already run as systemd services. An
operator can see whether a job is waiting for another unit, a shared lock,
memory headroom or disk space. When conditions clear, systemd starts the
existing service under its configured account and resource limits.

## Install

Use a tagged release of the source on a Linux host with Python 3.10+ and
systemd. The single-file executable needs no Python dependencies.

```sh
./build.sh /tmp/jobharbour.pyz
sudo install -m 755 /tmp/jobharbour.pyz /usr/local/bin/jobharbour
sudo install -d -m 755 /etc/jobharbour
sudo install -m 644 examples/config.json /etc/jobharbour/config.json
# Edit the copy to name your existing services and set their admission rules.
sudo jobharbour check
sudo install -m 644 examples/jobharbour{.service,.timer,-request@.service} /etc/systemd/system/
sudo systemctl edit jobharbour.timer
# Add [Unit] and Before=example-backup.service on the following line.
sudo systemctl daemon-reload
sudo systemctl enable --now jobharbour.timer
```

A managed service must use `Type=oneshot`, `Restart=no` and
`RemainAfterExit=no`. Let Jobharbour be its sole starter so it can reliably
attribute the systemd result to the queued request. For a service called
`example-backup.service`, update its existing timer's target to
`Unit=jobharbour-request@example-backup.service` in a `[Timer]` drop-in.
If the base timer already declares `Unit=`, update that assignment in
the timer you maintain. systemd keeps the earlier explicit target instead
of replacing it with a second assignment in a drop-in.
Add each managed service to the dispatcher's `Before=` line. The active
dispatcher timer references those services so systemd retains their exit
status after short runs [according to its unit lifecycle rules](https://www.freedesktop.org/software/systemd/man/latest/systemd.unit.html#Unit%20Garbage%20Collection).
This ordering dependency leaves the jobs' launch schedule with the
dispatcher. Keep the original schedule and persistence settings. Reload systemd and
restart the timer to apply its new target. Repeat for each opted-in job.

```sh
sudo jobharbour request example-backup.service
sudo jobharbour report
gh auth status
jobharbour github OWNER/REPO --workflow ci.yml
```

The GitHub command reads recent Actions runs using the operator's existing
`gh` login. It can run on a laptop. A Linux dispatcher needs no GitHub
credentials. GitHub keeps control of its runners, branch checks, queues
and cancellation policies.

## How admission works

- At most one managed job runs at a time on each host. Requests for the
  same service coalesce while it is queued, running or waiting for retry.
  Higher priorities go first. Waiting jobs gain one priority point per
  `age_seconds` (default 60).
- Each job can declare `block_units`, `locks` (absolute paths to existing
  advisory lock files or directories), `min_available_mib`, `max_memory_full_avg60` (kernel
  PSI percentage) and `min_free_mib` (path-to-MiB map). Unavailable required
  readings defer admission. These are point-in-time checks. Keep systemd
  cgroup limits and any existing shared locks in the service itself.
- You can also observe `watch_units` and `watch_locks` without managing their
  schedules. `report` includes the live systemd result, restart count,
  available cgroup memory readings and current host headroom.
- Automatic retries are off by default. For an idempotent job, configure
  `retry_exit_codes`, `max_attempts` and `retry_delay_seconds`. Each
  subsequent retry doubles the delay. Signals, timeouts and cgroup kills
  remain visible as failures. Keep provider quotas and application
  checkpoints in the original job.
- `reserve_before` maps protected systemd timers to a minimum buffer in
  seconds. A lower-priority job waits near those triggers, or when their
  schedule cannot be read. The buffer grows to fit the slowest of the last
  eight successful runs plus a 25% margin. The configured minimum still
  applies on a new installation or after fast runs.
- The queue and the last request per service live under
  `/var/lib/jobharbour`, written atomically. If a reboot or missing start
  receipt makes it impossible to tell whether a dispatch ran, the request
  becomes `uncertain`. Inspect the unit journal and its own output before
  explicitly requeuing it with `sudo jobharbour resolve example-backup.service`.
  Queued work survives a reboot.

The timer submits work to existing units. Routine starts require a system
manager with permission to start the configured services. Keep the executable,
policy, units and state directory writable only by trusted administrators.
The report reads selected systemd properties and resource counters and
does not publish logs.

To take a managed job back to its original schedule, let its dispatched
work drain, remove its timer drop-in, reload systemd and restart its original
timer. Remove that job from the policy after checking the queue.

## Development

```sh
python3 -m unittest discover -s tests -v
./build.sh /tmp/jobharbour.pyz
/tmp/jobharbour.pyz --config examples/config.json check
```

## Dashboard

Run Jobharbour on your workstation and open the private loopback URL it prints.

```sh
jobharbour dashboard --host build-worker --host production --github OWNER/REPO
jobharbour dashboard --host build-worker --manage
```

The dashboard uses SSH aliases already configured for your account. Each remote
Linux host needs the current Jobharbour executable at
`/usr/local/bin/jobharbour`, systemd with JSON timer reporting, and existing
non-interactive sudo access to the Jobharbour subcommands you use. GitHub Actions
uses the workstation's existing `gh` login. Omit `--host` to read the local
Linux systemd manager and the local Jobharbour policy.

The inventory combines systemd's installed service timers, running and failed
services, and the jobs in the Jobharbour policy. It shows descriptions,
calendar and interval rules, triggers and queue decisions. GitHub Actions
runs are read-only. An elapsed timer indicates that a request or job was
triggered. Jobharbour reports the managed service's run result separately.

Management is opt-in. The dashboard can queue a managed service, pause future
starts and resume automatic admission. New timer requests still coalesce
while paused. An uncertain dispatch can be requeued explicitly after
inspection. Running jobs finish under systemd. The same controls are available
through `jobharbour pause UNIT`, `jobharbour resume UNIT` and the existing
`request` and `resolve` commands.

Keep the printed link private. The dashboard binds to loopback and exchanges
the link for a browser session. Keep the listener on the operator's machine
and use SSH for remote hosts.

## Agent feedback

`sudo jobharbour feedback --limit 50` returns the latest admission decisions
as JSON for a local watchdog, runbook agent or SSH consumer. Events describe
queueing, holds, dispatch, retry, pause and completion. Deduplicate using
the service name and its `sequence` counter from the same host. The last 32
changes per service are retained. The feed runs no callback and makes no
network calls.

`report` and the dashboard also keep the last completed run's result, queue
wait and measured runtime while a new request waits. An agent can use these
alongside the workload's own completion receipt to distinguish proven work
from a dispatch or a deferral.
