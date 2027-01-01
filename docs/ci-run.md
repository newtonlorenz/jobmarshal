# Measure a CI worker and profile its tests

Only use a trusted checkout and an isolated runner. The local manifest chooses
each executable and argument. A remote claim names a task in this manifest.
Plan data, results and lease messages do not need command strings.

```python
import sys
from jobmarshal.ci_run import execute, snapshot

worker = snapshot("builder", slots=2, reserve_mib=512, labels=["python"],
                  cost_per_hour=None)
task = {"id": "test.config", "argv": [sys.executable, "-m", "unittest", "tests.test_config"],
        "timeout_seconds": 120}
if worker["slots"] and worker["available_mib"] >= worker["reserve_mib"] + 256:
    result = execute(task, worker["id"])
    print(result)
```

CPU affinity and visible cgroup v2 quotas bound the requested slots. The
available memory measurement includes the tightest visible cgroup limit
before the reserve. On macOS the fallback counts only free pages. A failed
measurement offers no work. Linux CPU, memory and I/O pressure appear when
available. Set a relative `speed` of 1 for the reference machine. Use one
currency across the fleet. A zero hourly cost means free capacity. Use
`None` if the rate is unknown.

A task runs directly in a new session with closed input. It inherits the
working directory, environment, filesystem access and hard limits of this
worker. Run it with the minimum permissions it needs. Keep secrets out of
the environment, manifest and task logs. Both output streams go to the
worker's stderr. The returned record contains no command, output or
exception text. Use a disposable container or similar outer boundary for
untrusted code, forced worker termination and tasks that leave their group.

The default timeout is 600 seconds. A heartbeat callback, when supplied,
must confirm ownership before launch and periodically until completion.
An exception, an explicit false response or silence for a full interval
stops the task group with `heartbeat_lost`. Keep the transport timeout
shorter than the interval and the interval below one third of the lease.
A worker that loses contact cannot decide if work is safe to repeat.

The record includes elapsed seconds, CPU seconds, peak resident MiB and the
exit code. Unix `wait4` measures each task independently. Peak RSS is a
high-water mark and may undercount concurrent children. Budget additional
room for multi-process test suites. A zero exit gives `passed`, a non-zero
ordinary exit gives `failed`, and launch failure, timeout, lost heartbeat
or a signal gives `error`. A passing test process does not prove that the
whole suite ran. Account for every planned task before accepting the build.
