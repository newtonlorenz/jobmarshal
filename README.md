# JobMarshal

**Keep heavy jobs from colliding and CI runners from sitting idle.**

JobMarshal queues systemd services until they have the resources to run, explains
each wait and checks that jobs produced fresh output. For CI, it can size a
parallel step or split tests across runners you already own.

[![Tests](https://github.com/newtonlorenz/jobmarshal/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/newtonlorenz/jobmarshal/actions/workflows/tests.yml)
[![Latest release](https://img.shields.io/github/v/release/newtonlorenz/jobmarshal?color=367856)](https://github.com/newtonlorenz/jobmarshal/releases/latest)
[![MIT licence](https://img.shields.io/badge/licence-MIT-367856)](LICENSE)

[Try it offline](#try-it-offline) · [GitHub Action](#github-actions) · [Linux setup](docs/operator-guide.md#linux-dispatcher) · [Dashboard](#dashboard) · [Contribute](#contribute)

[![JobMarshal example forecast. Four tests on two runners take 90 seconds with round-robin placement and 60 seconds with JobMarshal.](docs/assets/forecast.svg)](#try-it-offline)

## Try it offline

Clone once, then run the demo on Linux or macOS with Python 3.10+.
It calls the real scheduling code with synthetic inputs. It needs no packages,
credentials, systemd access or running services.

```sh
git clone --depth 1 https://github.com/newtonlorenz/jobmarshal.git
cd jobmarshal
python3 -m examples.demo
```

```text
Simulated host  /  3072 MiB available, 512 MiB reserved
  import.service   eligible
  backup.service   hold      lane occupied: database
  index.service    eligible

CI forecast  /  2 single-slot runners
  east   api 50s + lint 10s
  west   ui 40s + unit 20s
  Round-robin 90s  /  JobMarshal 60s
```

The import and backup share a database. The higher-priority import goes first
while the index can run alongside it. Reduce the available memory and the index has to wait too.

```sh
python3 -m examples.demo --memory-mib 2048
```

The CI example gives one runner both long tests under round-robin scheduling.
Pairing each with a short test saves 30 seconds in the **forecast**. Actual
times depend on your workload and coordination overhead.
[Change the inputs](examples/demo.py) or try `--runners 3`.

## Where to start

| Problem | First step |
| --- | --- |
| A backup stalls the morning import | [Preview conflicts in shadow mode](docs/planning.md) before changing any timers. |
| A job exits successfully but yesterday’s data is still live | [Check a fresh file or a per-run receipt](docs/outcomes.md). |
| The next sync could finish too late | [Forecast when output will go stale](docs/improving.md#output-age-and-exceptional-waits) and optionally give the queued sync a priority boost. |
| A faster batch might deliver less work | [Try a reversible policy change](docs/improving.md#try-one-change-and-undo-it-unless-it-helps) and compare verified output, delays and retries. |
| CI runs out of memory | [Size a parallel step](#github-actions) using CPU and memory limits. |
| Two jobs want the same server | [Plan both placements together](docs/coordination.md#plan-several-services-together) so a flexible job leaves room for one with fewer options. |
| One runner is busy while others sit idle | [Plan a distributed run](#distributed-ci) with past timings and memory peaks. |
| The same test keeps failing on different branches | [Compare workflow reports](docs/ci-insights.md) from your existing GitHub CLI login. |
| A scheduled run went missing | [Trace the decision](docs/operator-guide.md#investigate-a-missed-job) and [account for every trigger](docs/slots.md). |

## GitHub Actions

On a Linux runner with Python 3.10+, pytest and pytest-xdist installed, add
these steps after checkout and dependency setup. Set the memory figures to
match your tests. The action itself needs no GitHub token.

```yaml
- uses: newtonlorenz/jobmarshal@f2774fc0b4324c17b2768e1d7cac62920d85c9d5 # v0.14.0
  id: capacity
  with:
    max-workers: 8
    worker-mib: 768
    reserve-mib: 1024
    wait-seconds: 30
- name: Run tests
  env:
    WORKERS: ${{ steps.capacity.outputs.workers }}
  shell: bash
  run: |
    [[ "$WORKERS" =~ ^[1-9][0-9]*$ ]] || exit 1
    python3 -m pytest -n "$WORKERS"
```

If no worker fits within 30 seconds, the sizing step fails. GitHub keeps
control of runner assignment, cancellations and required checks.
[All inputs and outputs](docs/action.md) · [How capacity is calculated](docs/coordination.md#size-a-parallel-test-step)

## Distributed CI

**Experimental and opt-in.** Give trusted workers the same checkout and a
[manifest of independent commands](examples/ci.json). A single coordinator
leases tasks, tracks heartbeats and collects results. Only tasks explicitly
marked safe to replay can be reassigned after a lost lease. Require
`ci status` to pass before accepting the build.

[Run two modules locally](docs/distributed-ci.md#run-two-modules-locally) · [Connect machines over SSH](docs/distributed-ci.md#two-machines-over-ssh) · [Plan for time or cost](docs/ci-plan.md) · [Handle worker loss](docs/ci-leases.md)

## Dashboard

See which jobs are running, which are waiting and what needs attention.
The private dashboard opens on your workstation and reads remote Linux
hosts through SSH. Controls are opt-in. This example uses synthetic data.

[![Read-only JobMarshal dashboard with two hosts, a failed export, a queued backup and upcoming triggers](docs/assets/dashboard.png)](docs/operator-guide.md#dashboard)

## Install and operate

Download the [single-file executable or npm archive](https://github.com/newtonlorenz/jobmarshal/releases/latest)
and verify it against `SHA256SUMS`. Both use Python 3.10+ with no third-party
Python dependencies. The Linux dispatcher works with existing systemd
oneshot services and keeps a durable local queue.

Choose repeatable jobs such as backups and imports. Requests for an already
pending job are combined. Use a separate event queue if every submission
must execute. Keep existing service limits and locks in place.

[Installation](docs/operator-guide.md#quick-start-on-macos-or-linux) · [Linux dispatcher](docs/operator-guide.md#linux-dispatcher) · [Existing Jobharbour hosts](docs/operator-guide.md#existing-jobharbour-installations) · [Operator guide](docs/operator-guide.md) · [Release history](https://github.com/newtonlorenz/jobmarshal/releases)

## Contribute

Start with a [good first issue](https://github.com/newtonlorenz/jobmarshal/contribute)
or [share a scheduling problem](https://github.com/newtonlorenz/jobmarshal/issues/new/choose).
A small example that makes the wrong decision is especially useful. Use
invented service names, paths and timings. Keep real logs and credentials private.

[Contributor guide](CONTRIBUTING.md) · [Share card](https://github.com/newtonlorenz/jobmarshal/blob/main/docs/assets/social.png) · [MIT licence](LICENSE)
