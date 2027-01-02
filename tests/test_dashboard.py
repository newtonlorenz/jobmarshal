import json
import tempfile
import threading
import unittest
from argparse import Namespace
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path

from jobmarshal.dashboard import Handler, Operator
from jobmarshal.inventory import cadence, description
from jobmarshal.queue import locked


class DashboardHTTP(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        config = root / "config.json"
        config.write_text(json.dumps({"jobs": {"copy-check.service": {}}}))
        self.directory = root / "state"
        args = Namespace(host=[], manage=True, config=config, state_dir=self.directory, github=None)
        self.operator = Operator(args, None)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.local_host = f"127.0.0.1:{self.server.server_port}"
        self.server.operator = self.operator
        worker = threading.Thread(target=self.server.serve_forever)
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def call(self, method, path, headers=None, value=None):
        client = HTTPConnection("127.0.0.1", self.server.server_port, timeout=4)
        try:
            client.request(method, path, body=json.dumps(value) if value is not None else None, headers=headers or {})
            response = client.getresponse()
            return response.status, response.read()
        finally:
            client.close()

    def valid_headers(self):
        return {"Origin": f"http://{self.server.local_host}", "Content-Type": "application/json",
                "Cookie": f"jobmarshal={self.operator.session}", "X-JobMarshal-Token": self.operator.token}

    def test_application_checks_follow_only_the_selected_host_and_refresh(self):
        from unittest.mock import patch
        path = self.directory.parent / "private.json"
        report = {"host": "build01", "checked_at": "1970-01-01T00:01:00Z",
                  "findings": [{"key": "catalogue", "state": "alert", "message": "private text"}]}
        path.write_text(json.dumps(report))
        args = Namespace(host=["west", "east"], legacy_host=False, manage=False, state_dir=self.directory,
                         github=None, health_report=[f"west={path}"], require_health=["west/reader.service/catalogue"])
        operator = Operator(args, None)
        def snapshot(name, *args, **kwargs):
            return {"host": "build01" if name == "west" else "build02", "checked_at": 80,
                    "jobs": [{"unit": "reader.service", "managed": False, "state": "running"},
                             {"unit": "jobmarshal.service", "managed": False, "state": "scheduled",
                              "timers": [{"unit": "jobmarshal.timer", "active": "active"}]}]}

        with patch("jobmarshal.dashboard.ssh", side_effect=snapshot):
            data = operator.overview()
            self.assertFalse(data["can_manage"])
            self.assertNotIn("private", json.dumps(data))
            west, east = data["hosts"]
            self.assertEqual(west["advice"]["issues"][0]["problem"], "output_alert")
            self.assertNotIn("health", east["advice"])
            report["findings"][0]["state"] = "ok"
            path.write_text(json.dumps(report))
            self.assertEqual(operator.read_host("west")["advice"]["issues"], [])
            path.unlink()
            self.assertEqual(operator.read_host("west")["advice"]["health"][0]["state"], "unavailable")
        for spec in ([], ["east/reader.service/catalogue"], ["west/invalid"]):
            args.require_health = spec
            with self.assertRaises(ValueError):
                Operator(args, None)

    def test_assets_and_local_host_guard(self):
        self.assertEqual(self.call("GET", "/")[0], 403)
        self.assertEqual(self.call("GET", "/api/overview")[0], 403)
        self.assertEqual(self.call("GET", f"/session/{self.operator.session}")[0], 303)
        self.assertEqual(self.call("GET", "/", self.valid_headers())[0], 200)
        for path in ("/app.js", "/triage.js"):
            self.assertEqual(self.call("GET", path, self.valid_headers())[0], 200)
        self.assertEqual(self.call("GET", "/", {"Host": "untrusted.test"})[0], 403)

    def test_manual_actions_require_local_origin_token_and_manage_mode(self):
        action = {"action": "pause", "host": "local", "unit": "copy-check.service"}
        valid = self.valid_headers()
        for rejected in ({"Origin": "https://untrusted.test"}, {"X-JobMarshal-Token": "invalid"}, {"Cookie": ""}):
            self.assertEqual(self.call("POST", "/api/action", {**valid, **rejected}, action)[0], 403)
        self.operator.manage = False
        self.assertEqual(self.call("POST", "/api/action", valid, action)[0], 403)
        self.operator.manage = True
        with locked(self.directory) as (_, state):
            self.assertEqual(state, {})

    def test_manual_request_stays_inside_catalogue_and_uses_durable_queue(self):
        valid = self.valid_headers()
        action = {"action": "request", "host": "local", "unit": "copy-check.service"}
        self.assertEqual(self.call("POST", "/api/action", valid, {**action, "unit": "unknown.service"})[0], 400)
        self.assertEqual(self.call("POST", "/api/action", valid, {**action, "action": "stop"})[0], 400)
        self.assertEqual(self.call("POST", "/api/action", valid, action)[0], 200)
        self.assertEqual(self.call("POST", "/api/action", valid, {**action, "action": "pause"})[0], 200)
        with locked(self.directory) as (_, state):
            self.assertEqual(state["copy-check.service"]["state"], "queued")
            self.assertTrue(state["copy-check.service"]["paused"])


    def test_scoped_operator_records_only_allowed_controls(self):
        args = self.operator.args
        args.allow_unit = ["local/copy-check.service"]
        args.allow_action = ["pause", "resolve"]
        self.server.operator = self.operator = Operator(args, None)
        valid = self.valid_headers()
        action = {"host": "local", "unit": "copy-check.service", "action": "pause"}
        for update in ({"action": "resolve"}, {"action": "request"}, {"unit": "other.service"},
                       {"reason": "arbitrary private text"}):
            self.assertEqual(self.call("POST", "/api/action", valid, {**action, **update})[0], 400)
        self.assertEqual(self.call("POST", "/api/action", valid, action)[0], 200)
        with locked(self.directory, "controls") as (_, audit):
            self.assertEqual(len(audit["actions"]), 1)
            self.assertEqual(audit["actions"][0]["result"], "acknowledged")
            self.assertNotIn(self.operator.token, json.dumps(audit))


class Inventory(unittest.TestCase):
    def test_transient_description_never_returns_its_launch_command(self):
        self.assertEqual(description({"Transient": "yes", "Description": "/usr/bin/example --key private"}),
                         "Transient systemd service")
        self.assertEqual(description({"Description": "Copy site assets"}), "Copy site assets")


    def test_calendar_and_multiple_monotonic_triggers(self):
        entries = {
            "TimersCalendar": ["{ OnCalendar=Sun *-*-* 06:17:00 Europe/Berlin ; next_elapse=Sun 2027-01-03 }"],
            "TimersMonotonic": ["{ OnBootUSec=3min ; next_elapse=3min }",
                                "{ OnUnitActiveUSec=10min ; next_elapse=3w 5d }"],
        }
        self.assertEqual(cadence(entries), [
            {"kind": "OnCalendar", "value": "Sun *-*-* 06:17:00 Europe/Berlin"},
            {"kind": "OnBoot", "value": "3min"},
            {"kind": "OnUnitActive", "value": "10min"},
        ])
