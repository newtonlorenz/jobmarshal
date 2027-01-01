# JobMarshal

**Decide which jobs can run now, where they fit and whether they finished.**
JobMarshal queues scheduled Linux services and splits independent CI tests
across trusted runners. It uses live capacity and past results to keep busy
machines responsive and records the reason when work has to wait.

Imagine an archive rebuild and a time-critical import both need the same
database. Give the import priority, tell JobMarshal about the shared lock,
and reserve enough time before the next import. The rebuild waits in the
queue instead of starting a process that spends its timeout waiting for the
lock. The original service still owns its code, account and resource limits.

| If you need to… | Start here |
| --- | --- |
| See which jobs would clash without changing a schedule | [Preview admission in shadow mode](docs/planning.md) |
| Keep a server responsive while background work runs | [Set memory, CPU and I/O limits](docs/planning.md) |
| Find out why a successful job left stale data | [Verify a file or per-run receipt](docs/outcomes.md) |
| Supervise several servers from one machine | [Open the private dashboard](#dashboard) |
| Choose a host for a portable job | [Preview placement over SSH](docs/coordination.md) |
| Keep a parallel test step within a runner’s resources | [Use the GitHub Action](docs/action.md) |
| Divide a test suite across machines | [Run distributed CI](#distributed-ci) |
| Balance speed and cost using past results | [Plan a run](docs/ci-plan.md) |
| Compare queue delays and failures across repositories | [Analyse CI reports](docs/ci-insights.md) |
| Find repeated test failures across commits | [Inspect CI failures](#investigate-a-missed-job) |

## What changes when you install it?

You choose which timers to connect. Each host keeps its own durable queue.
Repeated triggers for pending work join the existing request. You can see
how many triggers were combined, how long the job waited, how much time the
whole service took and whether it produced evidence of completion.

Use this for repeatable jobs such as imports, backups and indexing. Keep a
separate event queue when every event needs a distinct execution. Admission
does not interrupt a running service or move its files to another machine.
GitHub still assigns runners, handles cancellations and enforces branch checks.

## Try it without changing a schedule

From a source checkout with Python 3.10 or later, validate the example
policy. The second command is optional and reads your repository through an
already authenticated GitHub CLI.

```sh
python3 -m jobmarshal --config examples/config.json check
python3 -m jobmarshal github OWNER/REPO --limit 20 --runner-details 20 --failure-logs 5
```

The example checks available memory, disk space, memory pressure and a
conflicting import service before admitting a backup. Replace the service
names and thresholds with your own before installing anything.

## Distributed CI

A slow test suite can leave one runner busy long after the others finish.
Give JobMarshal a list of independent test commands and a recent capacity
sample from each runner. It checks labels, CPU slots, memory and configured
pressure limits, then compares projected time or cost with round-robin
placement. Every worker rechecks local conditions before starting a command.

Try the included tests in a trusted clone with Python 3.10+ and SQLite.
This creates a temporary coordinator directory and runs two modules locally.

```sh
set -e
work=$(mktemp -d)
python3 -m jobmarshal ci snapshot --runner local > "$work/local.json"
python3 -m jobmarshal ci plan examples/ci.json "$work/local.json"
python3 -m jobmarshal ci init examples/ci.json "$work/local.json" --state "$work" --run demo
python3 -m jobmarshal ci worker examples/ci.json --runner local --state "$work" --run demo
python3 -m jobmarshal ci status --state "$work" --run demo > "$work/results.json"
python3 -m jobmarshal ci insights --history "$work/results.json"
```

For separate machines, follow the [distributed CI guide](docs/distributed-ci.md).
This is an experimental, opt-in mode. A single coordinator records leases and
accepts one result per task. Lost workers can leave uncertain work.
Only explicitly replay-safe tests may run again. A CI workflow must check
`ci status` before accepting a build. GitHub or GitLab still owns the
workflow, runner assignment and merge rules.

## Quick start on macOS or Linux

Download the npm archive and checksum file from the
[GitHub release](https://github.com/newtonlorenz/jobmarshal/releases/tag/v0.14.0).
The CLI uses Python 3.10+ from your path. It has no npm dependencies or
installation scripts. GitHub Actions reporting uses your local GitHub CLI login.

```sh
base=https://github.com/newtonlorenz/jobmarshal/releases/download/v0.14.0
curl -fLO "$base/jobmarshal-0.14.0.tgz"
curl -fLO "$base/SHA256SUMS"
grep '  jobmarshal-0.14.0.tgz$' SHA256SUMS | shasum -a 256 -c - &&
  npm install -g --offline --ignore-scripts ./jobmarshal-0.14.0.tgz
jobmarshal --version
jobmarshal github OWNER/REPO --limit 10
```

You can also build `jobmarshal.pyz` from source and run it with Python.
Use the Linux installation below to start managing jobs. Keep a system
dispatcher on a trusted, root-owned installation separate from your npm prefix.

## Existing Jobharbour installations

Keep your existing dispatcher, timer targets, policy and queue in place.
Use the new operator with the old host by adding `--legacy-host` to
`agent-check` or `dashboard`. This applies to every SSH alias in the command.
Remote management stays on the same host executable. No action gets repeated
on a second executable. Do not start a parallel dispatcher for the same jobs.

```sh
jobmarshal agent-check --host build-worker --legacy-host --expect example-backup.service
jobmarshal dashboard --host build-worker --legacy-host
```

## Linux dispatcher

Use a tagged release of the source on a Linux host with Python 3.10+ and
systemd. The single-file executable needs no Python dependencies.
The same source produces identical executable bytes regardless of checkout
timestamps or timezone. Compare its SHA-256 with the release checksum.
The npm smoke test also rebuilds it from the installed npm package.

```sh
./build.sh /tmp/jobmarshal.pyz
sudo install -m 755 /tmp/jobmarshal.pyz /usr/local/bin/jobmarshal
sudo install -d -m 755 /etc/jobmarshal
sudo install -m 644 examples/config.json /etc/jobmarshal/config.json
# Edit the copy to name your existing services and set their admission rules.
sudo jobmarshal check
sudo install -m 644 examples/jobmarshal{.service,.timer,-request@.service} /etc/systemd/system/
sudo systemctl edit jobmarshal.timer
# Add [Unit] and Before=example-backup.service on the following line.
sudo systemctl daemon-reload
sudo systemctl enable --now jobmarshal.timer
```

A managed service must use `Type=oneshot`, `Restart=no` and
`RemainAfterExit=no`. Let JobMarshal be its sole starter so it can reliably
attribute the systemd result to the queued request. For a service called
`example-backup.service`, update its existing timer's target to
`Unit=jobmarshal-request@example-backup.service` in a `[Timer]` drop-in.
If the base timer already declares `Unit=`, update that assignment in
the timer you maintain. systemd keeps the earlier explicit target instead
of replacing it with a second assignment in a drop-in.
Add each managed service to the dispatcher's `Before=` line. The active
dispatcher timer references those services so systemd retains their exit
status after short runs [according to its unit lifecycle rules](https://www.freedesktop.org/software/systemd/man/latest/systemd.unit.html#Unit%20Garbage%20Collection).
This ordering dependency leaves the jobs' launch schedule with the
dispatcher. Keep the original schedule and persistence settings. Reload systemd and
verify the loaded target and next trigger. Test the switch on a disposable timer first. Restarting a persistent timer can cause an immediate catch-up run. Repeat for each opted-in job.

```sh
sudo jobmarshal request example-backup.service
sudo jobmarshal report
gh auth status
jobmarshal github OWNER/REPO --workflow ci.yml
```

The GitHub command reads recent Actions runs using the operator's existing
`gh` login. It can run on a laptop. A Linux dispatcher needs no GitHub
credentials. GitHub keeps control of its runners, branch checks, queues
and cancellation policies.

## How admission works

- By default one managed job runs per host. Independent lanes can opt into parallel starts. Requests for the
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
  `/var/lib/jobmarshal`, written atomically. If a reboot or missing start
  receipt makes it impossible to tell whether a dispatch ran, the request
  becomes `uncertain`. Inspect the unit journal and its own output before
  explicitly requeuing it with `sudo jobmarshal resolve example-backup.service`.
  Queued work survives a reboot.

The timer submits work to existing units. Routine starts require a system
manager with permission to start the configured services. Keep the executable,
policy, units and state directory writable only by trusted administrators.
The report reads selected systemd properties and resource counters and
does not publish logs.

To take a managed job back to its original schedule, let its dispatched
work drain, remove its timer drop-in, reload systemd and restart its original
timer. Remove that job from the policy after checking the queue.

## Monitor freshness and capacity

For a five-minute sync, set `freshness_seconds` to `600` and configure a
receipt. Run `jobmarshal agent-check` from your monitor. It flags old or
unknown output even while another attempt is running. A long wait records
pressure, swap activity and active units. Inspect the evidence before
changing concurrency.

On a fleet, preview with `jobmarshal route render.service --host east --host west`.
Only use interchangeable hosts without a local schedule for that service.
JobMarshal compares remaining memory, available slots, CPU load and pressure,
and holds placement when it cannot establish ownership from fresh snapshots.
One coordinator keeps the placement ledger. A lost acknowledgement requires
investigation before any further action.

## Adaptive scheduling

Start with [shadow mode and admission rules](docs/planning.md) to compare a
proposed policy with current jobs. In the dashboard the timeline shows scheduled
work, Infrastructure shows live capacity, Intelligence explains decisions and
Agents lists investigations. JobMarshal can verify a fresh output before
declaring success and track repeated failures even after a later recovery.

- [Output checks, failure classes and cooldowns](docs/outcomes.md)
- [Host placement and capacity-aware CI workers](docs/coordination.md)
- [Service incidents and schedule monitoring](docs/telemetry.md)
- [Recommendations, reversible policy trials and incident reports](docs/improving.md)

## Development

See the [contributor guide](CONTRIBUTING.md) for the architecture and test matrix.

```sh
python3 -m unittest discover -s tests -v
./build.sh /tmp/jobmarshal.pyz
/tmp/jobmarshal.pyz --config examples/config.json check
```

## Investigate a missed job

Start with the retained [decision log](docs/slots.md) on the queue host.
Use the expected calendar to find requests that never reached the queue.
Compare [matched windows](docs/scorecard.md) only after checking coverage,
committed work, cost and pressure. An empty successful run proves no throughput.

```sh
jobmarshal trail import.service --state failed --limit 20
jobmarshal calendar --timer import.timer --since 1704067200 --before 1704153600 > calendar.json
jobmarshal slots import.service --expected calendar.json --submissions triggers.json
jobmarshal scorecard before.json after.json
jobmarshal agent-check --watch reader.service --history ~/.local/state/jobmarshal
jobmarshal github OWNER/REPO --workflow tests.yml --limit 100 --runner-details 20 --failure-logs 5
```

Daemon observations can reveal restarts. Check application progress separately.
Opt in to `--failure-logs N` to group Python test failures by test name,
exception and a fingerprint of the normalised message. The report separates
earlier attempts and flags incomplete log coverage. Raw logs stay out of the report.
Runner details use extra read-only GitHub requests and report partial coverage.
`runs_without_jobs` lists runs whose complete job response was empty at
inspection time. Check their status before attributing delays to a runner.
`utilisation` is each runner's busy share of the sampled window and
`discarded_seconds` its time on cancelled jobs. `advice` names saturated or idle
runners, unstable jobs and failures shared by several commits.
An unassigned job has a job record. Failed lookups count as partial coverage.
See [planning](docs/planning.md) for deadlines, recurrence and upstream lag,
and [outcomes](docs/outcomes.md) for per-attempt receipts and replay safety.

## Dashboard

Run JobMarshal on your workstation and open the private loopback URL it prints.

```sh
jobmarshal dashboard --host build-worker --host production --github OWNER/REPO
jobmarshal dashboard --host build-worker --manage
```

The dashboard uses SSH aliases already configured for your account. Each remote
Linux host needs the current JobMarshal executable at
`/usr/local/bin/jobmarshal`, systemd with JSON timer reporting, and existing
non-interactive sudo access to the JobMarshal subcommands you use. GitHub Actions
uses the workstation's existing `gh` login. Omit `--host` to read the local
Linux systemd manager and the local JobMarshal policy.

The inventory combines systemd's installed service timers, running and failed
services, and the jobs in the JobMarshal policy. It shows descriptions,
calendar and interval rules, triggers and queue decisions. GitHub Actions
runs are read-only. An elapsed timer indicates that a request or job was
triggered. JobMarshal reports the managed service's run result separately.

Management is opt-in. The dashboard can queue a managed service, pause future
starts and resume automatic admission. New timer requests still coalesce
while paused. For a restricted session, pass `--manage --allow-action pause
--allow-unit build-worker/import.service`. Repeat flags to widen that scope.
Requeueing uncertain work requires explicit `--allow-action resolve`, the
current attempt identifier and confirmation that the receipt was inspected.
The latest 1,000 dashboard actions retain local UID, reason and acknowledgement
under `--audit-dir` (default `~/.local/state/jobmarshal`). Inspect any pending
or unconfirmed action before repeating it. The UID identifies the process
owner. Never share a session between operators. Running jobs finish under systemd. The same controls are available
through `jobmarshal pause UNIT`, `jobmarshal resume UNIT` and the existing
`request` and `resolve` commands.

Keep the printed link private. The dashboard binds to loopback and exchanges
the link for a browser session. Keep the listener on the operator's machine
and use SSH for remote hosts.

## Agent feedback

`sudo jobmarshal feedback --limit 50` returns the latest admission decisions
as JSON for a local watchdog, runbook agent or SSH consumer. Events describe
queueing, holds, dispatch, retry, pause and completion. Deduplicate using
the service name and its `sequence` counter from the same host. The queue carries the last 32
changes per service. The feed runs no callback and makes no network calls.

For older decisions, run `sudo jobmarshal decisions example-backup.service`.
The [private decision log](docs/telemetry.md#decision-history) rotates
automatically. Use its sequence cursor to page forward. The agent catches up
from this log when a busy job has rolled past its live feed.

`report` and the dashboard also keep the last completed run's result, queue
wait and measured runtime while a new request waits. An agent can use these
alongside the workload's own completion receipt to distinguish proven work
from a dispatch or a deferral.

### Monitoring hook

Use the operator CLI as a read-only check in a monitoring or agent workflow.
The remote host only needs the 0.3 inventory interface.

```sh
jobmarshal agent-check --host build-worker --expect example-backup.service --max-wait 3600
```

Omit `--host` for local checks. Repeat `--expect` for each service that must
have an active JobMarshal request timer. All managed services are inspected,
including those queued only by hand. The command assumes the standard
`jobmarshal.timer` dispatcher. It prints JSON and exits with one of these codes.

- **0** means no intervention is indicated. Follow the individual decisions.
  Wait for eligible work, respect pauses and verify workload receipts after
  successful exits.
- **1** means investigate the listed issues. These include missing scheduled
  jobs, timers bypassing the queue, failed or uncertain attempts, or a wait
  exceeding the threshold (one hour by default, excluding planned backoff).
  After three good samples, a running attempt exceeding both five minutes and
  twice the slowest recent success triggers a progress check.
- **2** means the check could not assess the host. Treat missing evidence as
  unknown. Never trigger a replacement run on that basis.

An agent can deduplicate job advice by host, unit, sequence **and action**.
The action can change as a wait grows without a new queue event. Track timer
and configuration issues separately by host, unit and problem. The check never
starts, stops or retries a service.

### Check application output

A running service may still serve stale data. Supply a trusted local snapshot
from the same host's application monitor. The operator reads the file locally,
including when `--host` is set. Keep one private file per host. Set `host` at the source
to the exact hostname reported by `inventory`, which may differ from the SSH
alias. Missing or mismatched host identity returns exit 2. For example:

```json
{"host":"worker01","checked_at":"2026-01-01T10:00:00Z","findings":[{"key":"catalogue","state":"alert"}]}
```

```sh
jobmarshal agent-check --host build-worker --health-report ./monitor.json \
  --require-health reader.service/catalogue --health-max-age 900
```

Repeat `--require-health` to associate checks with services in inventory.
Only selected keys and states appear in the report. An `alert` adds an issue
(exit 1). Missing, duplicate or unrecognised states, an unreadable report,
a future timestamp or expired evidence return exit 2, preserving other
findings. Use a timezone-aware ISO timestamp and a regular JSON file up to
1 MiB. Maximum age is 1–86,400 seconds, default 900. These checks do not
credit a scheduled run, authorise a retry or alter admission.

To show these results in the dashboard’s Agents view, prefix each report
and check with its configured host alias (or `local` for local inventory).
Refresh the file atomically from your monitor. The dashboard reads it again
on each refresh and does not run the monitor or grant control rights.

```sh
jobmarshal dashboard --host build-worker --host spare \
  --health-report build-worker=./monitor.json \
  --require-health build-worker/reader.service/catalogue
```

### Measuring improvements

Run this check regularly from one operator account. Keep the directory private.

```sh
jobmarshal agent-check --host build-worker --expect example-backup.service \
  --history "$HOME/.local/state/jobmarshal"
```

Each service has two rolling seven-day event windows grouped by original request
time. A successful systemd exit counts once per request. Outstanding, failed
and uncertain requests stay in the denominator. The check reports extra
attempts, first-attempt successes, longest observed wait to first dispatch
and the age of any current request. A window with no requests has a null
success fraction. A trigger that never reached the queue cannot be counted
as a request. Cross-check scheduled triggers and workload receipts before
drawing conclusions.

For frequent jobs, use `history[unit].daily_windows` to compare the last
seven **completed UTC dates** with the preceding seven, independently of
the 32-event limit. Each window includes requests, verified and exit-only
successes, first-attempt successes, coalesced submissions and cumulative time
to first start. A missing date marks coverage partial, including for infrequent
jobs. A populated date alone cannot establish that every scheduled trigger
arrived. Compare the same service and schedule across both windows.

The operator keeps compact local records for 14 days plus the latest request.
No job logs, commands or secrets are collected. With pre-0.7 hosts, sample often
enough to see at least one overlapping event in the 32-event feed. Check `gap_at` and
`full_coverage` before comparing windows. A reset or reordered snapshot can
return exit 2. Preserve the old directory and start a fresh history after
confirming a host replacement.

For an improvement cycle, identify one cause of missed work, reproduce it
with a test and change one scheduling rule at a time. Compare equivalent
jobs after rollout. Reject a change that trades fewer errors for missed
triggers, longer waits, excess retries or missing output. Share a small
synthetic reproduction when contributing a fix. Keep private job names,
host paths and production data out of public issues.
