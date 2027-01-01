# Compare CI reports and task history

Save one report per repository for the same period. Run limits count workflow
runs, so check the dates of the resulting samples before comparing projects.

```sh
jobmarshal github example/app --limit 50 --runner-details 50 --failure-logs 20 > app.json
jobmarshal github example/lib --limit 50 --runner-details 50 --failure-logs 20 > lib.json
jobmarshal ci insights --history history.json app.json lib.json
```

Omit `--history` for GitHub alone. Omit the report files for task history
alone. The history file takes a list of task receipts or an object containing
that list under `results`. Keep reports private. Insights reads saved data and
makes no network calls or changes to workflows.

- **Runners.** Compare queue and execution p95 for each repository and runner.
  The larger tail is labelled only with at least five samples of each kind.
  A long wait can include approvals and concurrency limits. It does not prove a
  capacity shortage. Timings include earlier attempts. Cancelled execution
  time is reported separately. Runner percentiles are never averaged together.
- **Failures.** A repeat needs the same test identifier, error class and
  normalised fingerprint on two distinct failed runs. Each run counts once
  across matrix jobs. Only its current attempt qualifies. Repository names
  scope run IDs and branch counts. Matching signatures suggest a shared
  problem but need investigation. Supersession candidates can overlap
  cancellations and require confirmation of the original PR.
- **Coverage.** Check sampled and partial runs, earlier failed attempts and
  the failure log counts per repository. Missing detail is null. A limited
  sample or unrecognised log can hide failures. Only counts and identifiers
  from the saved evidence are used. No job log text is returned.
- **Tasks.** Use stable, distinct task IDs across projects. Failed and errored
  attempts count separately. Timing and memory use successful attempts.
  Flags identify p95 at least 60 seconds, peak memory at least 1,024 MiB,
  and variation across five or more successes when p95 is at least twice the
  median and at least one second higher. Mean CPU cores divides total CPU
  seconds by total elapsed seconds on paired measurements. Parallel work can
  exceed one core. Different runner speeds can contribute to variation.

Each comparison accepts up to 100 repositories and returns at most 50 rows
each for runners, recurring signatures and tasks, ordered by queue p95,
affected runs and task p95 respectively. `omitted` gives the remaining
counts. Totals cover the whole input sample.
