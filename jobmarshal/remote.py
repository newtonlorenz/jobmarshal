"""Shared SSH transport for the dashboard, agent hook and fleet coordinator."""

import json
import re
import shlex
import subprocess
import sys


HOST_ALIAS = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}")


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
