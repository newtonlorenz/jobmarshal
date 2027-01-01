# Plan a portable CI run

Split a trusted checkout into independent tasks. Each task needs an ID
and its local argument list. Keep the revision and IDs consistent across
workers. Here is a small `manifest.json`.

```json
{
  "revision": "example-42",
  "tasks": [
    {"id": "test.config", "argv": ["python3", "-m", "unittest", "tests.test_config"],
     "seconds": 18, "memory_mib": 512, "priority": 5, "labels": ["python"], "replay_safe": true},
    {"id": "test.build", "argv": ["python3", "-m", "unittest", "tests.test_build"],
     "seconds": 30, "memory_mib": 1024, "labels": ["python"]}
  ]
}
```

Collect a [fresh snapshot](ci-run.md) on each runner. For a local preview,
run these commands in the same directory.

```sh
jobmarshal ci snapshot --runner east --slots 2 --label python --reserve-mib 512 > east.json
jobmarshal ci plan manifest.json east.json
```

Pass additional snapshot files to compare runners. Every task must fit
somewhere. A partial plan exits 1 and lists the reasons for each held task.
Use new snapshots before initialising a run. A preview reserves no capacity.

## Interpret the estimates

- Supply previous result lists or coordinator status files with repeated
  `--history FILE` arguments, oldest first. Use one project and comparable
  tasks. Change a task's ID when the work changes substantially.
- The planner takes the 75th percentile of the latest 20 successful
  durations for each task. It normalises seconds by the source runner's
  speed, using the recorded speed if supplied, then the current snapshot,
  then 1. Without history, use the task estimate or 60 seconds. A runner
  with twice the reference speed takes half the estimated time.
- The memory estimate is the greater of the declared budget (default
  512 MiB) and 125% of the largest measured peak in those samples. A
  missing peak cannot lower the declared budget. Allow extra headroom
  for subprocesses and shared fixtures.
- Higher priority goes first (default 0). Within each priority the planner
  tries longer tasks first. The default `"objective": "time"` favours
  the earliest finish. This controls queue order, with no pre-emption
  or cross-run dependency barrier.
- Set `"objective": "cost"` and supply `--cost-per-hour` on snapshots to
  favour the smallest extra charge for each placement, then the earliest
  finish. Estimated cost is the sum of each runner's busiest slot duration
  in hours times its rate. Use explicit zero for free capacity. An unknown
  rate excludes that runner from cost optimisation and makes the total
  unknown when used for speed. Include no startup or idle charges in
  comparisons unless they are reflected in your input rates.
- `baseline_seconds` and `baseline_cost` simulate round-robin placement in
  manifest order within priority, under the same limits. If that baseline
  wins on the selected objective, the planner keeps it. All estimates
  exclude queueing outside the plan, setup and recovery time. Incomplete
  plans have no whole-run estimates. Confirm savings with measured runs.

## Admission and recovery

IDs and labels start with an ASCII letter or digit and use at most 128
letters, digits, dots, underscores or hyphens. The runner must have every
required label. Offline runners, snapshots older than 60 seconds or over
five seconds ahead, missing memory and zero free slots cannot accept work.

Optional manifest limits `max_memory_full_avg60`, `max_io_full_avg60` and
`max_cpu_some_avg60` are percentages. Missing or excessive readings hold
the runner when the corresponding limit is set. The largest stall percentage
among signals common to eligible runners discounts predicted speed, down to
a minimum of 1% of its configured value.

Run one worker per zero-based slot. Tasks on a slot execute serially.
The sum of slot memory peaks plus the runner reserve must fit the observed
available memory even if a test overruns. Each runner leaves one slot able
to fit its largest compatible task. Only tasks explicitly marked
`replay_safe` receive alternative placements. Each alternative runner offers
one shared fallback slot so simultaneous recoveries cannot spend the same
headroom twice. Use distinct runner IDs for independently limited resources,
never multiple names for the same CPU or memory pool. Recheck capacity on
the worker and keep hard limits in place.
