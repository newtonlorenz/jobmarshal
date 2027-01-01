# Coordinate a CI run

Use one trusted coordinator with a private local state directory. Each
runner has its own checkout of the same revision, reviewed manifest and
isolated test environment. Keep the runner IDs unique across the fleet.
Allow only trusted peers to access the coordinator. A manifest digest
detects configuration differences. It cannot verify the files on disk or
authenticate a worker.

Create a plan from fresh measurements, then initialise a unique run on the
coordinator. The following example uses one measured slot on each runner.

```sh
jobmarshal ci init tests.json east.json west.json --run build-151 \
  --lease-seconds 60 --max-attempts 2
```

On each runner, use that machine's own ID. This example uses the default
coordinator state directory and the fixed SSH command
`/usr/local/bin/jobmarshal ci rpc`. A local worker can omit
`--coordinator` and use the same `--state` directory as `init`.

```sh
jobmarshal ci worker tests.json --run build-151 --runner east --coordinator control
```

Run one worker per planned slot. For two slots use `--slots 2` and a
different zero-based `--slot` on each process. The worker rechecks local
capacity and honours the higher of its own and the planned memory reserve.

Collect the verdict on the coordinator with the same run ID.

```sh
jobmarshal ci status --run build-151 > build-151.json
```

Only a complete pass exits zero. Each passing result needs an explicit
zero exit code and no failure reason. A worker can finish its part while
another test fails. Check the coordinator's verdict before accepting the build.
The report includes task states, attempts, runners and measurements. Reuse
the file with `--history build-151.json` in a later plan.

## Read the time and cost figures

`runner_busy_seconds` counts elapsed time on each runner for this run.
The clock starts at the first accepted heartbeat and stops at completion,
lease expiry or the current time for active work. Overlapping slots on one
runner count once. Lost attempts count through expiry, even if a process
stopped earlier. `busy_seconds` adds these times across runners.
`replays` counts launches after the first attempt for each task.

`estimated_cost` applies each runner's `cost_per_hour` to its busy time.
It is null if any runner used has no rate. Treat this as a comparison
estimate. Actual bills can include idle time, rounding and shared hosts,
and separate runs may count the same runner time.

## What happens after a disconnect?

- The coordinator commits a claim before replying. An active lease occupies
  one runner slot across all runs in its state directory. A worker reconnecting
  with the same identity can retrieve the existing claim. Heartbeats renew it
  using the coordinator's clock. The worker must stop work if renewal fails.
- When several plans share a runner, the coordinator adds all active memory
  reservations before granting work. Their sum must fit the smallest active
  snapshot budget, including the new plan. Each budget is measured available
  memory less that plan's reserve. Use consistent runner IDs and slot numbers.
- If the local capacity check fails, the worker can decline the claim before
  the first heartbeat. This releases the slot and memory and refunds the
  attempt. The first heartbeat supplies fresh `headroom_mib` after reserves.
  Under one lock the coordinator checks the new task plus all started work
  against this headroom and the tightest applicable budget. Unstarted
  claims wait their turn for that check. A `declined` reply requeues the
  task and refunds the attempt. Only an accepted first heartbeat permits
  launch and completion. Subsequent heartbeats renew the lease.
- An expired lease becomes **uncertain** unless the task explicitly sets
  `"replay_safe": true` and has attempts left. The limit includes the initial
  attempt. A failed test or reported execution error is terminal.
- The planner may provide pre-vetted alternatives for replay-safe tasks.
  A standby can take unclaimed work after one lease period from initialisation,
  or recover an expired attempt. Eligible higher-priority work takes
  precedence even on a standby. A late completion cannot replace a newer
  result. A repeated identical completion for the same token is acknowledged.
- A lost heartbeat cannot prove that the original process stopped. Only
  mark work replay-safe when overlapping attempts in separate workspaces
  are harmless. Keep deployments, messages and other side effects out of
  replayable test commands.
- A run stays **pending** while any task is queued or leased. Review
  **uncertain** runs using the original logs and outputs before deciding
  whether another run is safe.

The coordinator stores its ledger in `ci-leases.sqlite3`. Keep that file
private, including any SQLite journals. Keep workers on the same coordinator
after a restart. Independent coordinators or stale copies cannot enforce
the same leases. Run IDs remain bound to the initial assignments, manifest
and lease policy. Use a new ID for a new build.
