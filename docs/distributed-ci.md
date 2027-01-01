# Use a small fleet for CI

JobMarshal works inside an existing CI workflow or as a local command.
It schedules individual test commands on workers you provision. Use this
when checks are independent, their costs differ and the same trusted
checkout is available on multiple machines.

## Start with a preview

1. Prepare an isolated workspace on each machine at the **same commit**.
   Install the same JobMarshal version and dependencies everywhere. Use a
   fresh run ID per attempt, for example a project ID, pipeline ID and
   attempt number joined by hyphens.
2. Start from [the example](../examples/ci.json). Set `revision` to the
   actual commit, give each task a stable ID and specify a local argument
   list. A changed manifest is rejected. The caller must verify the checkout
   itself. Never place secrets in task arguments.
3. Collect samples and [plan the run](ci-plan.md). A snapshot expires after
   60 seconds. Set memory budgets for shared fixtures and subprocesses.
   Keep the same runner ID for the same physical set of slots across builds.
   Each runner must represent a separate capacity budget.
4. Save the [aggregate verdict](ci-leases.md) even on failure. Supply it with
   `--history` on future plans, oldest first. Compare actual wall time,
   peak memory, failed tests and retries on identical inputs. A prediction
   includes neither checkout time nor network and scheduling overhead.

## Run two modules locally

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

## Two machines over SSH

Use a dedicated unprivileged account on an existing coordinator. Keep its
SQLite state on local durable storage. The coordinator must survive worker
loss. One service account owns a fleet. Only trusted peers may access this
account. There is no built-in authentication or multi-tenant isolation.

For unlabelled one-slot runners, the coordinator can collect snapshots over
SSH. The example uses the same checkout as the local example, with a unique run ID.
Install the CLI at `/usr/local/bin/jobmarshal` on each participant. Use
existing SSH aliases with non-interactive access and verified host keys.

```sh
# Coordinator. Use explicit snapshots instead of discovery for labels,
# pricing, a different reserve, or runner-specific slot limits.
jobmarshal ci discover east west > runners.json
jobmarshal ci plan examples/ci.json runners.json
jobmarshal ci init examples/ci.json runners.json --run project-451-1
```

Discovery offers one slot per host by default. Use `discover --slots N` to
offer up to N per host, subject to CPU limits. Start one worker per
planned slot, including standbys if desired. On a machine with multiple
slots set `--slots` to the offered count and `--slot` to its zero-based index.
Run the following in parallel,
each in its own workspace, with `control` pointing to the coordinator.

```sh
# On east
jobmarshal ci worker examples/ci.json --run project-451-1 --runner east --coordinator control
# On west
jobmarshal ci worker examples/ci.json --run project-451-1 --runner west --coordinator control
```

Run the final check on the coordinator even if workers disconnect.

```sh
jobmarshal ci status --run project-451-1 > results.json
```

**Only exit zero from this final check means every task passed.** Workers
return transport and execution-loop health. They cannot certify the build.
A passed result verifies the command's exit status. Test frameworks should
reject empty suites and validate any required outputs themselves.

## CI integration and trust

In GitHub Actions use a preparation job, a worker matrix with fail-fast off
and a final job that runs even after a worker failure. In GitLab use equivalent
stages with a parallel matrix. Each worker needs a trusted manifest, isolated
checkout and access to the same coordinator. Keep existing required checks
until a non-blocking comparison shows equivalent coverage. The separate
[GitHub Action](action.md) only sizes an individual step.

Use a protected runner pool. Never give untrusted pull request code access
to the coordinator, production data or long-lived credentials. A trusted
supervisor can instead connect an isolated worker with `--stdio`. Read one
newline-delimited JSON request at a time from the worker, verify the run,
runner and action, send it to `ci rpc` on the coordinator via stdin with EOF,
then return the one-line reply. Never log lease tokens. Reserve stdout for
this protocol. Test output goes to stderr. See [process limits](ci-run.md)
and [recovery semantics](ci-leases.md). The single coordinator is a point
of availability. Do not start a second ledger as a failover.

For a read-only overview across projects, combine saved [CI reports](ci-insights.md).
