"""Loopback-only dashboard using the operator's existing SSH and GitHub access."""

import hmac
import json
import re
import secrets
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from pathlib import Path

from . import agent, controls, inventory, queue
from .remote import HOST_ALIAS, ssh


ACTIONS = {"request", "pause", "resume", "resolve"}
ASSETS = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
          "/triage.js": ("triage.js", "text/javascript"), "/style.css": ("style.css", "text/css")}
CONTENT_POLICY = "default-src 'self'; base-uri 'none'; frame-ancestors 'none'; object-src 'none'"


class Operator:
    def __init__(self, args, github):
        if len(args.host) > 10 or any(not HOST_ALIAS.fullmatch(host) for host in args.host):
            raise ValueError("use up to ten simple SSH host aliases")
        self.hosts = list(dict.fromkeys(args.host)) or ["local"]
        self.remote = bool(args.host)
        self.reports = {}
        self.required = {}
        self.max_age = getattr(args, "health_max_age", 900)
        for spec in getattr(args, "health_report", []):
            host, _, path = spec.partition("=")
            if host not in self.hosts or not path or host in self.reports:
                raise ValueError("expected one HOST=FILE per monitored host")
            self.reports[host] = Path(path)
        for spec in getattr(args, "require_health", []):
            host, _, check = spec.partition("/")
            self.required.setdefault(host, []).append(check)
        if self.reports.keys() != self.required.keys():
            raise ValueError("pair health reports with required checks on the same hosts")
        for checks in self.required.values():
            agent.health_checks(checks, self.max_age)
        self.manage = args.manage
        self.actions = set(getattr(args, "allow_action", None) or ("request", "pause", "resume"))
        self.targets = set(getattr(args, "allow_unit", []))
        for target in self.targets:
            host, _, unit = target.partition("/")
            if host not in self.hosts or not queue.UNIT.fullmatch(unit) or not unit.endswith(".service"):
                raise ValueError("use a configured HOST/UNIT for --allow-unit")
        self.audit_dir = getattr(args, "audit_dir", args.state_dir)
        self.args = args
        self.github = github
        self.session = secrets.token_urlsafe(32)
        self.token = secrets.token_urlsafe(32)

    def policy(self):
        return queue.policy(json.loads(self.args.config.read_text()))

    def read_host(self, name):
        try:
            if self.remote:
                data = ssh(name, "inventory", legacy=self.args.legacy_host)
            else:
                data = inventory.collect(self.args.state_dir, self.policy())
            advice = agent.assess(data, [], 3600, legacy=getattr(self.args, "legacy_host", False))
            if name in self.reports:
                agent.check_health(advice, self.reports[name], self.required[name], self.max_age,
                                   {job["unit"] for job in data["jobs"]})
            return {"name": name, **data, "advice": advice}
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            return {"name": name, "error": str(error)}

    def read_ci(self):
        if not self.args.github:
            return None
        try:
            return self.github(self.args.github, self.args.workflow, 30)
        except (OSError, ValueError, subprocess.SubprocessError):
            return {"repository": self.args.github, "error": "GitHub Actions unavailable. Check your gh login."}

    def overview(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            ci = pool.submit(self.read_ci)
            hosts = list(pool.map(self.read_host, self.hosts))
            return {"hosts": hosts, "ci": ci.result(), "can_manage": self.manage,
                    "allowed_actions": sorted(self.actions), "allowed_units": sorted(self.targets),
                    "token": self.token if self.manage else None}

    def action(self, payload):
        if not self.manage or not isinstance(payload, dict) or set(payload) - {"reason", "resolution_id"} != {"action", "host", "unit"}:
            raise ValueError("invalid action")
        action, host, unit = payload["action"], payload["host"], payload["unit"]
        if (not all(isinstance(value, str) for value in (action, host, unit))
                or action not in ACTIONS or host not in self.hosts
                or not queue.UNIT.fullmatch(unit) or not unit.endswith(".service")):
            raise ValueError("invalid action target")
        if action not in self.actions or (self.targets and f"{host}/{unit}" not in self.targets):
            raise ValueError("control not allowed for this session")
        reason = payload.get("reason", "operator")
        if not isinstance(reason, str) or reason not in ("operator", "maintenance", "recovery", "receipt_checked"):
            raise ValueError("invalid control reason")
        if action == "resolve" and reason != "receipt_checked":
            raise ValueError("confirm inspection of the original receipt before requeueing")
        resolution = payload.get("resolution_id")
        if action == "resolve":
            if not isinstance(resolution, str) or not re.fullmatch(r"[a-f0-9]{32}", resolution):
                raise ValueError("inspect the current uncertain attempt on a compatible host")
        elif resolution is not None:
            raise ValueError("unexpected resolution")
        return controls.audit(self.audit_dir, action, host, unit, reason,
                              lambda: self.execute(action, host, unit, resolution), resolution)

    def execute(self, action, host, unit, resolution):
        if self.remote:
            options = ("--expected-resolution", resolution) if resolution else ()
            return ssh(host, action, unit, *options, legacy=self.args.legacy_host)
        jobs = self.policy()["jobs"]
        if action in {"pause", "resume"}:
            return queue.set_paused(self.args.state_dir, jobs, unit, action == "pause")
        return queue.request(self.args.state_dir, jobs, unit, None, resolve=action == "resolve",
                             expected_resolution=resolution)


class Handler(BaseHTTPRequestHandler):
    def send(self, status, value, mime="application/json"):
        data = json.dumps(value).encode() if mime == "application/json" else value
        self.send_response(status)
        self.send_header("Content-Type", f"{mime}; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", CONTENT_POLICY)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, _format, *_args):
        pass

    def valid_host(self):
        return self.headers.get("Host") == self.server.local_host

    def authorised(self):
        cookies = SimpleCookie(self.headers.get("Cookie", ""))
        session = cookies.get("jobmarshal")
        return session is not None and hmac.compare_digest(session.value.encode(), self.server.operator.session.encode())

    def do_GET(self):
        if not self.valid_host():
            self.send(403, {"error": "use the printed loopback address"})
        elif hmac.compare_digest(self.path.encode(), f"/session/{self.server.operator.session}".encode()):
            self.send_response(303)
            self.send_header("Location", "/")
            self.send_header("Set-Cookie", f"jobmarshal={self.server.operator.session}; Path=/; HttpOnly; SameSite=Strict")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Length", "0")
            self.end_headers()
        elif not self.authorised():
            self.send(403, {"error": "open the private dashboard link printed by JobMarshal"})
        elif self.path in ASSETS:
            name, mime = ASSETS[self.path]
            self.send(200, files("jobmarshal").joinpath("web").joinpath(name).read_bytes(), mime)
        elif self.path == "/api/overview":
            self.send(200, self.server.operator.overview())
        else:
            self.send(404, {"error": "page not found"})

    def do_POST(self):
        operator = self.server.operator
        token = self.headers.get("X-JobMarshal-Token", "")
        if (not self.valid_host() or not self.authorised() or not operator.manage
                or self.headers.get("Origin") != f"http://{self.server.local_host}"
                or not hmac.compare_digest(token.encode(), operator.token.encode())):
            self.send(403, {"error": "dashboard control is unavailable for this request"})
            return
        if self.path != "/api/action":
            self.send(404, {"error": "page not found"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 2048 or self.headers.get_content_type() != "application/json":
                raise ValueError("invalid request body")
            self.connection.settimeout(5)
            payload = json.loads(self.rfile.read(length))
            self.send(200, operator.action(payload))
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            self.send(400, {"error": str(error)})


def serve(args, github):
    with ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.operator = Operator(args, github)
        server.local_host = f"127.0.0.1:{server.server_port}"
        print(f"JobMarshal dashboard: http://{server.local_host}/session/{server.operator.session}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
