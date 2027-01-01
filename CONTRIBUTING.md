# Contributing to JobMarshal

Use Python 3.10 or later on Linux or macOS. The runtime has no third-party
dependencies. A change to admission should come with a small failing example,
the expected decision, and the evidence that would let the job resume.
Use invented unit names, paths and data in public examples.

## Your first pull request

1. Pick a [starter issue](https://github.com/newtonlorenz/jobmarshal/contribute)
   or [describe a workload](https://github.com/newtonlorenz/jobmarshal/issues/new/choose).
   A correction to an example is welcome too.
2. Fork the repository, clone your fork and create a branch from `main`.
   Run `python3 -m examples.demo` from the repository root to see the
   queue and CI planner make decisions without starting any jobs.
3. Reproduce the problem with a small synthetic case. Run the closest tests,
   for example `python3 -m unittest discover -s tests -p test_ci_plan.py`.
   For documentation changes, try the commands you edited.
4. Open a focused pull request against `main`. Include the command, result
   and any limitations. Keep discussion constructive and explain trade-offs.

## How a request moves through the system

1. A calendar timer or operator asks for one allowlisted oneshot. `queue.py`
   coalesces outstanding requests and saves state with a file lock, fsync and
   atomic rename. There is one dispatcher state directory per host.
2. `systemd.py` observes units, host pressure, locks and storage.
   `planning.py` applies capacity, dependency and priority rules.
   `inventory.py` uses the queue's ordered admission pass for simultaneous
   forecasts. Shadow candidates never take live capacity.
3. Before each launch, the dispatcher persists its intent and output
   baseline. systemd owns execution. On the next tick `outcomes.py` classifies
   the result, verifies configured receipts and applies bounded retry policy.
   Ambiguous starts need operator review. Never remove an active policy.
4. `telemetry.py` reads bounded manager events. `agent.py` advises and
   `history.py` measures outcomes. `remote.py` is the SSH boundary shared by
   the operator dashboard and fleet coordinator. Cross-host submissions use
   one durable placement ledger owned by the operator.
5. The GitHub Action and CLI both call `worker_capacity`. They measure the
   current runner. The workflow retains ownership of which work to run.
6. For distributed tests, `ci_plan.py` forecasts placements, `ci_leases.py`
   coordinates claims and `ci_run.py` runs local commands. `ci_insights.py`
   summarises receipts and saved workflow reports.

## Reproduce the checks

```sh
python3 -m unittest discover -s tests -v
JOBMARSHAL_STRESS_SCALE=100 python3 -m unittest discover -s tests -p test_stress.py
tests/npm_smoke.sh
./build.sh /tmp/jobmarshal.pyz
/tmp/jobmarshal.pyz --config examples/config.json check
```

The stress suite uses real concurrent queue clients, temporary files, abrupt
process exits and simulated service results. It checks retained history,
coalescing, replay prevention, capacity and eventual completion. Use a
disposable Linux VM for `sudo tests/systemd_smoke.sh /tmp/jobmarshal.pyz`.
It installs temporary units in the running service manager.

For dashboard changes, run `python3 tests/dashboard_smoke.py` with Python
Playwright and Chromium installed. Set `CHROME_PATH` to use an existing Chrome.
Include the failing viewport or inventory size and verify read-only behaviour
during slow or incomplete refreshes.

## Review

Explain how the change affects verified completion, wait time, retries and
missed triggers. Separate simulations from real observations. Include
upgrade and rollback instructions for any change to stored state or timer
ownership. Keep workload-specific rules in deployment configuration.
