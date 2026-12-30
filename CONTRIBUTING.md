# Contributing to JobMarshal

Use Python 3.10 or later on Linux or macOS. The runtime has no third-party
dependencies. A change to admission should come with a small failing example,
the expected decision, and the evidence that would let the job resume.
Use invented unit names, paths and data in public examples.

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
