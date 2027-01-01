# Fleet routing and CI capacity

## Choose a host for one request

Use `route` only for a portable service installed and tested on interchangeable
hosts. Each host keeps its existing systemd account, local policy and data
access. A route submits a service name. It never copies code, job payloads,
credentials or data. Keep host-specific jobs and services with their own
schedules on their original hosts.

Preview the exact set of allowed SSH aliases before submission.

```sh
jobmarshal route render.service --host east --host west
```

The operator checks each host over SSH using the same fixed executable and
non-interactive sudo as the dashboard. It considers managed, idle, eligible
services with a live dispatcher. Every listed host must return a fresh inventory.
Keep clocks synchronised. Samples older than 60 seconds or more than five
seconds ahead of the coordinator hold the entire request, as do missing
timestamps, unreachable hosts and work already active or uncertain on any
listed host. An active local timer (including a queue submission timer)
or automatic recurrence also holds the entire request. Choose a single
scheduling owner before enabling routing.

Each candidate shows spare MiB after the predicted job demand, host reserve
and outstanding memory commitments. The ranking compares the fraction of total
RAM left, discounting busy dispatcher slots, one-minute load per CPU and the
highest common 60-second CPU, memory or I/O stall percentage. Mixed-version
fleets use spare MiB if total RAM is missing and compare only pressure signals
available across all eligible hosts. A job's own resource gates still apply.
A tied score favours the alphabetically first alias. JobMarshal rechecks local
admission before starting work. A preview never reserves capacity.

After checking that the workload can safely run on either host, supply a
stable request ID and a private persistent directory on the operator machine.

```sh
jobmarshal route render.service --host east --host west \
  --submit --request-id render-481 --ledger "$HOME/.local/state/jobmarshal"
```

Use one coordinator, directory and ID for the lifetime of a request. The
operator locks the ledger and saves the chosen host before submitting to
its queue. Repeating the ID reports the saved decision without another
submission. Concurrent invocations sharing that ledger cannot dispatch the
same ID twice. Different machines or directories do not share this guarantee.
Keep IDs unique and retain the ledger while an ID might be replayed.

- `preview` and `queued` return exit 0. Check the destination's queue and
  output for completion. An overlapping local trigger may have coalesced.
- `held` returns 1. With no dispatch intent saved, a later check can try again.
- `uncertain` returns 1. Check the chosen host's queue, journal and output.
  Never fail over automatically on a lost acknowledgement. A process killed
  between saving the intent and receiving the reply leaves this same state.

For a fleet entirely on Jobharbour 0.3 use `--legacy-host`. Older hosts expose
the original memory, disk, lock, exclusivity and timer constraints. Modern
hosts must supply a live admission decision.

## Size a parallel test step

Use `ci-workers` on a Linux runner just before starting the parallel step.
Measure the peak incremental memory per worker and leave a reserve for shared
fixtures, the runner and other services. Example values follow.

```sh
workers=$(jobmarshal ci-workers --max-workers 8 --worker-mib 768 --reserve-mib 1024) || exit 1
python3 -m pytest -n "$workers"
```

The integer is bounded by the requested ceiling, CPU affinity, visible
cgroup v2 CPU quota, host available memory and remaining cgroup v2 memory
up to the lower of `memory.high` and `memory.max`. Ancestor limits count.
A fractional CPU quota still permits one worker. A zero worker result means
defer the step and recheck within the workflow's deadline. Unknown memory
also returns zero. Any calculation error returns non-zero. Never pass zero
to a tool that interprets it as unlimited parallelism. Add `--json` to see
the estimates. This point-in-time calculation leaves hard resource limits
and concurrency policies in force.

## Interpret Actions advice

The GitHub CLI report and dashboard distinguish runner backlog, approval
gates, possible supersession, cancellations and failed checks. A newer
revision with the same workflow and branch is a hint. Confirm PR identity
across forks. A first timeout, stale run or startup failure suggests reviewing
rerun safety only when a revision is known. Verify the failure was transient,
the SHA is still required and the workflow can safely be replayed. A repeated
failure needs investigation. The report never cancels or reruns a workflow.
