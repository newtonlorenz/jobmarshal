# Size a parallel step on GitHub Actions

Run JobMarshal on the same Linux runner immediately before the work. It uses
Python 3.10+ and Bash, needs no token or package installation, and runs no
workload itself. For example, in a repository with pytest and pytest-xdist
already installed, add these steps after checkout and dependency setup.

```yaml
- name: Measure runner capacity
  id: capacity
  uses: newtonlorenz/jobmarshal@v0.12.1
  with:
    max-workers: 8
    worker-mib: 768
    reserve-mib: 1024
    wait-seconds: 30
- name: Test
  env:
    WORKERS: ${{ steps.capacity.outputs.workers }}
  shell: bash
  run: |
    [[ "$WORKERS" =~ ^[1-9][0-9]*$ ]] || exit 1
    python3 -m pytest -n "$WORKERS"
```

Pin the action to a reviewed commit SHA in production. Set `max-workers` to
your concurrency ceiling and `worker-mib` to measured peak incremental memory.
Both are required positive integers. Allow for shared fixtures, the runner and
other services in `reserve-mib` (default 512, minimum 0).

If no worker fits, `wait-seconds` (default 0, maximum 300) allows another
reading every five seconds and at the deadline. Missing memory readings or
invalid settings fail immediately. An exhausted wait also fails the step.
Keep the normal success condition on the next step so an empty or zero value
can never request unlimited parallelism.

On success the outputs are decimal integers. `workers` is the positive
recommendation. `cpu-slots`, `memory-slots`, `available-mib` (before the
reserve) and `samples` explain the decision. The [ci-workers calculation](coordination.md#size-a-parallel-test-step)
measures a snapshot of available resources. Keep hard limits and runner
concurrency controls in place.
