"""Public CLI integration, including independent worker processes and a lost reply."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from jobmarshal import ci


class FleetCLI(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state = ["--state", str(self.root / "coordinator"), "--run", "build"]
        self.manifest = self.root / "manifest.json"
        self.spec = {"revision": "rev1", "tasks": [
            {"id": "test", "argv": [sys.executable, "-c", "print('Test output')"], "memory_mib": 1}]}
        self.manifest.write_text(json.dumps(self.spec))
        self.samples = self.root / "samples.json"
        self.samples.write_text(json.dumps([{"id": "local", "checked_at": int(time.time()),
                                             "slots": 1, "available_mib": 1024, "reserve_mib": 0}]))
        self.worker = ["worker", self.manifest, "--runner", "local", "--wait", "2", "--reserve-mib", "0"]

    def invoke(self, *args, code=0, payload=None):
        call = subprocess.run([sys.executable, "-m", "jobmarshal", "ci", *args], input=payload,
                              text=True, capture_output=True, timeout=20)
        self.assertEqual(call.returncode, code, call.stderr)
        return json.loads(call.stdout) if call.stdout else None

    def test_receipt_is_required_and_feeds_next_plan(self):
        preview = self.invoke("plan", self.manifest, self.samples)
        self.assertTrue(preview["complete"])
        self.assertNotIn("Test output", str(preview))
        self.invoke("init", self.manifest, self.samples, *self.state)
        self.assertEqual(self.invoke("status", *self.state, code=1)["pending"], 1)
        self.invoke(*self.worker, *self.state)
        report = self.invoke("status", *self.state)
        self.assertEqual(report["counts"]["passed"], 1)
        self.assertNotIn("Test output", str(report))
        saved = self.root / "status.json"
        saved.write_text(json.dumps(report))
        next_plan = self.invoke("plan", self.manifest, self.samples, "--history", saved)
        self.assertEqual(next_plan["assignments"][0]["samples"], 1)
        self.assertTrue(self.invoke("insights", "--history", saved)["tasks"])

    def test_no_pass_for_failed_test_or_mismatched_worker(self):
        self.spec["tasks"][0]["argv"][-1] = "raise SystemExit(7)"
        self.manifest.write_text(json.dumps(self.spec))
        self.invoke("init", self.manifest, self.samples, *self.state)
        self.manifest.write_text(json.dumps(dict(self.spec, revision="rev2")))
        self.invoke(*self.worker, *self.state, code=1)
        self.assertEqual(self.invoke("status", *self.state, code=1)["counts"]["queued"], 1)
        self.manifest.write_text(json.dumps(self.spec))
        self.invoke(*self.worker, *self.state)
        self.assertEqual(self.invoke("status", *self.state, code=1)["status"], "failed")

    def test_local_refusal_before_start_keeps_first_attempt(self):
        self.invoke("init", self.manifest, self.samples, *self.state)
        self.invoke(*self.worker, *self.state, "--wait", "0", "--reserve-mib", "1000000000", code=1)
        report = self.invoke("status", *self.state, code=1)
        self.assertEqual(report["counts"]["queued"], 1)
        self.invoke(*self.worker, *self.state)
        self.assertEqual(self.invoke("status", *self.state)["tasks"][0]["attempt"], 1)

    def test_stale_evidence_no_cost_and_remote_init_fail_closed(self):
        self.spec["objective"] = "cost"
        self.manifest.write_text(json.dumps(self.spec))
        self.assertFalse(self.invoke("init", self.manifest, self.samples, *self.state, code=1)["complete"])
        self.invoke("rpc", "--state", self.root, payload='{"action":"init"}', code=1)
        self.assertEqual(ci.discover(["-proxy"])[0]["online"], False)

    def test_disconnected_worker_never_runs_a_command_sent_by_coordinator(self):
        with subprocess.Popen([sys.executable, "-m", "jobmarshal", "ci", *self.worker,
                               "--run", "build", "--stdio"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True) as worker:
            stdout, stderr = worker.communicate('{"status":"leased","id":"other","argv":["bad"]}\n', timeout=10)
        self.assertEqual(json.loads(stdout)["action"], "claim")
        self.assertNotEqual(worker.returncode, 0)
        self.assertNotIn("Test output", stderr)

    def test_stdio_declined_at_launch_never_starts_task(self):
        replies = [{"status": "leased", "id": "test", "token": "token",
                    "lease_seconds": 60, "memory_mib": 1, "reserve_mib": 0},
                   {"status": "declined"}]
        with subprocess.Popen([sys.executable, "-m", "jobmarshal", "ci", *self.worker,
                               "--run", "build", "--wait", "0", "--stdio"], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as worker:
            try:
                for reply in replies:
                    request = json.loads(worker.stdout.readline())
                    worker.stdin.write(json.dumps(reply) + "\n")
                    worker.stdin.flush()
                stdout, stderr = worker.communicate(timeout=10)
            finally:
                if worker.poll() is None:
                    worker.kill()
        self.assertEqual(request["action"], "heartbeat")
        self.assertGreaterEqual(request["headroom_mib"], 1)
        self.assertNotEqual(worker.returncode, 0)
        self.assertEqual(stdout, "")
        self.assertIn("capacity unavailable", stderr)
        self.assertNotIn("Test output", stderr)

    def test_ssh_adapter_with_local_transport_and_separate_coordinator_home(self):
        # Exercise the actual CLI at both ends without requiring an SSH account.
        adapter = self.root / "ssh"
        adapter.write_text("""#!/bin/sh
set -eu
[ "$5" = "--" ] && [ "$7" = /usr/local/bin/jobmarshal ] || exit 2
shift 7
exec "$TEST_PYTHON" -m jobmarshal "$@"
""")
        adapter.chmod(0o700)
        with patch.dict(os.environ, HOME=str(self.root), TEST_PYTHON=sys.executable,
                        PATH=str(self.root) + os.pathsep + os.environ["PATH"]):
            discovery = self.invoke("discover", "east", "west")
            self.assertEqual([row["id"] for row in discovery], ["east", "west"])
            self.assertEqual([row["slots"] for row in discovery], [1, 1])
            self.invoke("init", self.manifest, self.samples, "--run", "build")
            self.invoke(*self.worker, "--run", "build", "--coordinator", "control")
            status = self.invoke("status", "--run", "build")
            self.assertEqual(status["status"], "passed")
            self.assertEqual(status["results"][0]["runner"], "local")
