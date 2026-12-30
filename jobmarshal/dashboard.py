"""Loopback-only dashboard using the operator's existing SSH and GitHub access."""

import hmac
import json
import re
import secrets
import shlex
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files

from . import inventory, queue


ACTIONS = {"request", "pause", "resume", "resolve"}
HOST_ALIAS = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}")
ASSETS = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
          "/style.css": ("style.css", "text/css")}
CONTENT_POLICY = "default-src 'self'; base-uri 'none'; frame-ancestors 'none'; object-src 'none'"


def ssh(host, *command, legacy=False):
    executable = "/usr/local/bin/jobharbour" if legacy else "/usr/local/bin/jobmarshal"
    call = ("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "--", host,
            shlex.join(("sudo", "-n", executable, *command)))
    try:
        return json.loads(subprocess.check_output(call, text=True, timeout=30, stderr=subprocess.PIPE))
    except subprocess.CalledProcessError as error:
        # Keep remote command output from entering the browser. The operator can inspect their SSH session.
        print(f"jobmarshal: {host}: {error.stderr.strip()[:400]}", file=sys.stderr, flush=True)
        raise ValueError(f"{host} could not run JobMarshal. Check SSH, sudo and its installed version.") from None


class Operator:
    def __init__(self, args, github):
        if len(args.host) > 10 or any(not HOST_ALIAS.fullmatch(host) for host in args.host):
            raise ValueError("use up to ten simple SSH host aliases")
        self.hosts = list(dict.fromkeys(args.host)) or ["local"]
        self.remote = bool(args.host)
        self.manage = args.manage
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
            from .agent import assess
            advice = assess(data, [], 3600, legacy=getattr(self.args, "legacy_host", False))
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
                    "token": self.token if self.manage else None}

    def action(self, payload):
        if not isinstance(payload, dict) or set(payload) != {"action", "host", "unit"}:
            raise ValueError("invalid action")
        action, host, unit = payload["action"], payload["host"], payload["unit"]
        if (not all(isinstance(value, str) for value in (action, host, unit))
                or action not in ACTIONS or host not in self.hosts
                or not queue.UNIT.fullmatch(unit) or not unit.endswith(".service")):
            raise ValueError("invalid action target")
        if self.remote:
            return ssh(host, action, unit, legacy=self.args.legacy_host)
        jobs = self.policy()["jobs"]
        if action in {"pause", "resume"}:
            return queue.set_paused(self.args.state_dir, jobs, unit, action == "pause")
        return queue.request(self.args.state_dir, jobs, unit, int(time.time()), resolve=action == "resolve")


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
            self.send(200, files("jobmarshal").joinpath("web", name).read_bytes(), mime)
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
