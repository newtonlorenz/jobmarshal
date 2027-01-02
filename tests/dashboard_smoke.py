"""Optional UI smoke check. Run with Python Playwright and its Chromium or CHROME_PATH."""

from datetime import datetime, timezone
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
                           "started_at": now - 414, "finished_at": now - 41, "verification": "verified", "exit_status": 0},
              "daily": {"2026-03-05": {"requests": 4, "succeeded": 3, "verified": 2}},
              "events": [{"state": "running", "coalesced": True, "at": now - 60, "sequence": 3},
                         {"state": "succeeded", "at": now - 41, "sequence": 4}]}
    job = {"unit": UNIT, "description": "Copy archive to a separate volume", "managed": True,
           "policy": {"lane": "backup", "max_attempts": 1, "depends_on": {"source.service": 3600}},
           "queue": queues, "state": "scheduled", "systemd": {},
           "timers": [{"unit": "archive-backup.timer", "target": "jobmarshal-request@" + UNIT,
                       "next": (now + 91) * 1000000, "cadence": [{"kind": "OnUnitInactive", "value": "5min"}]}]}
    shadow = {**job, "unit": "prepare-archive-" + "x" * 70 + ".service", "managed": False,
              "description": '<img src="bad">', "queue": {}, "state": "running",
              "shadow": {"decision": "hold", "reasons": ["Waiting for disk space"],
                         "single_handover": {"decision": "hold", "reasons": ["Shared lane busy"]}}}
    host = {"name": "worker", "jobs": [job, shadow], "checked_at": now, "max_parallel": 2,
            "resources": {"available_mib": 1234, "load1": 0.6, "cpu_count": 4,
                          "locks": {"/srv/work": {"held": True, "pid": 42}}},
            "journal": {"window_start": now - 86400, "window_end": now,
                        "coverage": "partial", "truncated": ["failures"]},
            "recommendations": [{"unit": UNIT, "kind": "memory_unreserved", "message": "Declare a reservation.",
                                 "sample": 12, "evidence": {}}],
            "trials": {"current": {UNIT: {"unit": UNIT, "patch": {"memory_mib": 700}, "status": "active",
                                           "reason": "match observed peaks"}}, "recent": []},
            "incidents": [{"unit": UNIT, "count": 4, "last_at": now - 510, "result": "timeout"}],
            "advice": {"health": [{"unit": UNIT, "key": "catalogue", "state": "stale"}],
                       "issues": [{"unit": UNIT, "problem": "output_unknown", "key": "catalogue"}],
                       "decisions": [{"unit": UNIT, "sequence": 4, "action": "verified",
                                                     "guidance": "The last receipt was verified."}]}}
    ci = {"repository": "example/demo", "runs": [{"workflowName": "Test", "headBranch": "fix-build",
                                                  "url": "javascript:alert(1)", "status": "in_progress"}],
          "advice": [{"id": 123, "action": "check_capacity", "reason": "Check runner labels"}]}
    return {"hosts": [host, {"name": "spare", "error": "No response"}],
            "ci": ci, "can_manage": True, "token": "test-token"}


def stress_inventory(report):
    """Eight busy hosts and a failed one, without contacting any real worker."""
    seed = report["hosts"][0]
    seed["jobs"][0]["timers"][0]["next"] = (seed["checked_at"] + 600) * 1000000
    jobs = [{**seed["jobs"][0], "unit": f"backup-{index:04d}.service", "shadow": seed["jobs"][1]["shadow"]}
            for index in range(250)]
    issues = [{"unit": job["unit"], "problem": "inspect_receipt"} for job in jobs]
    decisions = [dict(seed["advice"]["decisions"][0], unit=job["unit"]) for job in jobs]
    incidents = [dict(seed["incidents"][0], unit=job["unit"]) for job in jobs]
    report["hosts"][:1] = [dict(seed, name=f"worker-{index}", jobs=jobs, incidents=incidents,
                                 advice={"issues": issues, "decisions": decisions}) for index in range(8)]


def exercise(chrome, width):
    page = chrome.new_page(viewport={"width": width, "height": 900})
    report = snapshot()
    errors = []
    calls = []
    held = []
    delay = False
    page.on("pageerror", lambda exc: errors.append(str(exc)))

    def respond(route):
        path = route.request.url.removeprefix("http://localhost/")
        if path == "api/overview":
            if delay:
                held.append(route)
            else:
                route.fulfill(json=report)
        elif path == "api/action":
            payload = route.request.post_data_json
            calls.append((payload, route.request.headers.get("x-jobmarshal-token")))
            row = report["hosts"][0]["jobs"][0]["queue"]
            row["paused"] = payload["action"] == "pause"
            route.fulfill(json=row)
        elif path in ("", "style.css", "triage.js", "app.js"):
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
        if tab == "agents":
            page.get_by_text("Application checks", exact=True).wait_for()
            page.locator(".row").filter(has_text="catalogue").filter(has_text="stale").first.wait_for()
        if tab == "timeline":
            page.locator("#content").get_by_text("Request merged", exact=False).first.wait_for()
        if tab == "intelligence":
            page.get_by_text("75.0%").wait_for()
            page.get_by_text("Truncated: failures").wait_for()
            page.get_by_text("Declare a reservation.", exact=False).wait_for()
            page.locator(".row").filter(has_text="memory mib 700").filter(has_text="Trial active").wait_for()
        if path := os.environ.get("DASHBOARD_SHOTS"):
            page.screenshot(path=f"{path}/{width}-{tab}.png")
    page.locator('nav a[href="#overview"]').click()
    page.locator("#guide").click()
    page.locator("#help[open]").wait_for()
    page.keyboard.press("Escape")
    previous_theme = page.locator("html").get_attribute("data-theme")
    page.locator("#theme").click()
    assert page.locator("html").get_attribute("data-theme") != previous_theme
    page.keyboard.press("/")
    page.locator('#query:focus').wait_for()
    page.keyboard.type("worker archive verified")
    page.get_by_text("1 of 2 jobs").wait_for()
    page.keyboard.press("Enter")
    page.locator("#inspector[open]").wait_for()
    page.keyboard.press("Escape")
    page.get_by_role("button", name="Clear filters").click()
    page.locator("#filter").select_option("shadow")
    page.locator("#content .job-button").press("Enter")
    page.locator("dialog[open]").get_by_text("If only this job transfers").wait_for()
    page.locator("dialog[open]").get_by_text("Shared lane busy", exact=False).wait_for()
    page.keyboard.press("Escape")
    page.locator("#filter").select_option("managed")
    page.locator("#query").fill("archive")
    page.locator("#content .job-button").press("Enter")
    dialog = page.locator("dialog[open]")
    dialog.get_by_text("5min after target exit").wait_for()
    assert dialog.evaluate("node => node.scrollWidth <= node.clientWidth")
    dialog.get_by_text("verified", exact=True).wait_for()
    # A previous asynchronous close event can arrive after reopening the inspector.
    page.evaluate("""() => new Promise(resolve => {
        const dialog = document.querySelector("#inspector");
        dialog.addEventListener("close", () => resolve(true), { once: true });
        dialog.close();
        document.querySelector("#content .job-button").click();
    })""")
    page.locator("#query").dispatch_event("input")
    assert dialog.locator('[data-action="pause"]').count() == 1
    for action in ("pause", "resume"):
        dialog.locator(f'[data-action="{action}"]').click()
        dialog.locator('[data-action="resume"]' if action == "pause" else '[data-action="pause"]').wait_for()
        assert calls[-1] == ({"action": action, "host": "worker", "unit": UNIT, "reason": "operator"}, "test-token")
    # A slow refresh must not keep an old action alive, even between freshness ticks.
    page.keyboard.press("Escape")
    delay = True
    with page.expect_request("**/api/overview"):
        page.locator("#refresh").click()
    page.locator("#content .job-button").press("Enter")
    assert dialog.locator('[data-action="pause"]').is_enabled()
    later = int(time.time()) + 90
    page.clock.set_fixed_time(datetime.fromtimestamp(later, tz=timezone.utc))
    dialog.locator('[data-action="pause"]').dispatch_event("click")
    dialog.locator("#locked").wait_for()
    assert dialog.locator('[data-action="pause"]').is_disabled()
    assert len(calls) == 2 and len(held) == 1
    # Newly fetched data can itself be stale. A transport failure also keeps the last report read-only.
    held.pop().fulfill(json=report)
    page.get_by_text("worker · Stale host report", exact=False).wait_for()
    assert dialog.locator('[data-action="pause"]').is_disabled()
    page.keyboard.press("Escape")
    with page.expect_request("**/api/overview"):
        page.locator("#refresh").click()
    held.pop().abort()
    page.get_by_text("Refresh failed", exact=False).wait_for()
    page.locator("#content .job-button").press("Enter")
    assert dialog.locator('[data-action="pause"]').is_disabled()
    delay = False
    report["hosts"][0]["checked_at"] = later
    report["can_manage"] = False
    page.keyboard.press("Escape")
    page.locator("#refresh").click()
    page.get_by_text("Read only", exact=True).wait_for()
    page.locator("#content .job-button").press("Enter")
    dialog.wait_for()
    assert not dialog.locator("[data-action]").count()
    page.keyboard.press("Escape")
    host = report["hosts"][0]
    extra = {"unit": "monitor.service", "state": "failed", "managed": False, "timers": [],
             "queue": {}, "systemd": {"Transient": "no"}}
    exit_time = datetime.fromtimestamp(later - 90000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    host["jobs"].extend([extra, dict(extra, unit="once.service", systemd={
        "Transient": "yes", "ExecMainExitTimestamp": exit_time}),
        dict(extra, unit="scheduled.service", timers=host["jobs"][0]["timers"])])
    page.locator("#refresh").click()
    page.locator('nav a[href="#overview"]').click()
    page.locator(".incident").get_by_text("scheduled.service").wait_for()
    assert page.locator(".incident").count() == 1
    assert page.locator(".signals strong").all_text_contents() == ["1", "1", "1"]
    for key, unit in (("historical", "once.service"), ("infrastructure", "monitor.service"), ("recovered", UNIT)):
        page.locator(f".signals button.{key}").click()
        page.locator(".inventory .job-button", has_text=unit).wait_for()
        assert page.locator(".inventory").count() == 1
        page.locator('nav a[href="#overview"]').click()
    page.locator(".summary .attention").click()
    page.locator(".inventory .job-button").click()
    page.locator("#inspector code", has_text="journalctl").wait_for()
    assert not page.locator("#inspector [data-action]").count()
    page.keyboard.press("Escape")
    del host["jobs"][2:]
    page.get_by_role("button", name="Clear filters").click()
    page.locator("#host").select_option("spare")
    page.get_by_text("No host reports available.").wait_for()
    if width in (390, 1366):
        stress_inventory(report)
        page.locator("#query").fill("")
        page.locator("#host").select_option("")
        page.locator("#refresh").click()
        page.get_by_text("2000 of 2000 jobs").wait_for()
        for tab in ("overview", "timeline", "infrastructure", "intelligence", "agents", "jobs"):
            page.locator(f'nav a[href="#{tab}"]').click()
            page.locator(f'nav a[href="#{tab}"][aria-current]').wait_for()
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), tab
            assert page.locator("#content *").count() < 4000, tab
            if tab in ("timeline", "intelligence", "agents", "jobs"):
                rows = page.locator("#content .job-button")
                before = rows.count()
                page.locator("[data-more]").first.click()
                assert rows.count() == before + 30, tab
        page.locator("#query").fill("backup-0249.service")
        page.get_by_text("8 of 2000 jobs").wait_for()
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
