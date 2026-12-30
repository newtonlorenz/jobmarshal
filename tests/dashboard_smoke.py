"""Optional UI smoke check. Run with Python Playwright and its Chromium or CHROME_PATH."""

import os
import time
from pathlib import Path

from playwright.sync_api import sync_playwright


WEB = Path(__file__).resolve().parents[1] / "jobmarshal" / "web"
UNIT = "archive-backup.service"


def snapshot():
    now = int(time.time())
    queues = {"state": "succeeded", "reason": "receipt verified",
              "last_run": {"wait_seconds": 19, "duration_seconds": 373, "attempt": 1,
                           "finished_at": now - 41, "verification": "verified", "exit_status": 0},
              "daily": {"2026-03-05": {"requests": 4, "succeeded": 3, "verified": 2}},
              "events": [{"state": "succeeded", "at": now - 41, "sequence": 4}]}
    job = {"unit": UNIT, "description": "Copy archive to a separate volume", "managed": True,
           "policy": {"lane": "backup", "max_attempts": 1, "depends_on": {"source.service": 3600}},
           "queue": queues, "state": "scheduled", "systemd": {},
           "timers": [{"unit": "archive-backup.timer", "target": "jobmarshal-request@" + UNIT,
                       "next": (now + 91) * 1000000, "cadence": [{"kind": "OnUnitInactive", "value": "5min"}]}]}
    shadow = {**job, "unit": "prepare-archive-" + "x" * 70 + ".service", "managed": False,
              "description": '<img src="bad">', "queue": {}, "state": "running",
              "shadow": {"decision": "hold", "reasons": ["Waiting for disk space"]}}
    host = {"name": "worker", "jobs": [job, shadow], "checked_at": now, "max_parallel": 2,
            "resources": {"available_mib": 1234, "load1": 0.6, "cpu_count": 4,
                          "locks": {"/srv/work": {"held": True, "pid": 42}}},
            "journal": {"window_start": now - 86400, "window_end": now,
                        "coverage": "partial", "truncated": ["failures"]},
            "incidents": [{"unit": UNIT, "count": 4, "last_at": now - 510, "result": "timeout"}],
            "advice": {"issues": [], "decisions": [{"unit": UNIT, "sequence": 4, "action": "verified",
                                                     "guidance": "The last receipt was verified."}]}}
    ci = {"repository": "example/demo", "runs": [{"workflowName": "Test", "headBranch": "fix-build",
                                                  "url": "javascript:alert(1)", "status": "in_progress"}],
          "advice": [{"id": 123, "action": "check_capacity", "reason": "Check runner labels"}]}
    return {"hosts": [host, {"name": "spare", "error": "No response"}],
            "ci": ci, "can_manage": True, "token": "test-token"}


def exercise(chrome, width):
    page = chrome.new_page(viewport={"width": width, "height": 900})
    report = snapshot()
    errors = []
    calls = []
    page.on("pageerror", lambda exc: errors.append(str(exc)))

    def respond(route):
        path = route.request.url.removeprefix("http://localhost/")
        if path == "api/overview":
            route.fulfill(json=report)
        elif path == "api/action":
            payload = route.request.post_data_json
            calls.append((payload, route.request.headers.get("x-jobmarshal-token")))
            row = report["hosts"][0]["jobs"][0]["queue"]
            row["paused"] = payload["action"] == "pause"
            route.fulfill(json=row)
        elif path in ("", "style.css", "app.js"):
            route.fulfill(path=WEB / (path or "index.html"), headers={"Content-Security-Policy": "default-src 'self'"})
        else:
            route.abort()

    page.route("**/*", respond)
    page.goto("http://localhost/")
    page.get_by_text("spare · No response").wait_for()
    assert not page.locator("a[href^='javascript:']").count()
    for tab, expected in (("overview", "Next hour"), ("timeline", "Recent queue events"),
                          ("infrastructure", "Shared locks"), ("intelligence", "Waiting for disk space"),
                          ("agents", "Check runner labels"), ("jobs", "2 of 2 jobs")):
        page.locator(f'nav a[href="#{tab}"]').click()
        page.locator("#content").get_by_text(expected, exact=False).first.wait_for()
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), tab
        assert not page.locator("#content img").count()
        if tab == "intelligence":
            page.get_by_text("75.0%").wait_for()
            page.get_by_text("Truncated: failures").wait_for()
        if path := os.environ.get("DASHBOARD_SHOTS"):
            page.screenshot(path=f"{path}/{width}-{tab}.png")
    page.locator("#filter").select_option("managed")
    page.locator("#query").fill("archive")
    page.locator("#content .job-button").press("Enter")
    dialog = page.locator("dialog[open]")
    dialog.get_by_text("5min after target exit").wait_for()
    assert dialog.evaluate("node => node.scrollWidth <= node.clientWidth")
    dialog.get_by_text("verified", exact=True).wait_for()
    for action in ("pause", "resume"):
        dialog.locator(f'[data-action="{action}"]').click()
        dialog.locator('[data-action="resume"]' if action == "pause" else '[data-action="pause"]').wait_for()
        assert calls[-1] == ({"action": action, "host": "worker", "unit": UNIT}, "test-token")
    report["can_manage"] = False
    page.keyboard.press("Escape")
    page.locator("#refresh").click()
    page.get_by_text("Read only", exact=True).wait_for()
    page.locator("#content .job-button").press("Enter")
    dialog.wait_for()
    assert not dialog.locator("[data-action]").count()
    page.keyboard.press("Escape")
    page.locator("#host").select_option("spare")
    page.get_by_text("No host reports available.").wait_for()
    assert not errors, errors
    page.close()


if __name__ == "__main__":
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=os.environ.get("CHROME_PATH"))
        try:
            for size in (1366, 768, 390):
                exercise(browser, size)
        finally:
            browser.close()
