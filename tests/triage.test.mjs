import { test } from "node:test";
import assert from "node:assert/strict";
import "../jobmarshal/web/triage.js";

const { classify } = globalThis.JobTriage;
const unit = "compact.service";
const now = Date.UTC(2026, 3, 10, 12) / 1000;
const day = 86400;
const host = { checked_at: now };
const failed = { unit, managed: false, state: "failed", timers: [], queue: {},
  systemd: { Transient: "yes", ExecMainExitTimestamp: "Thu 2026-04-09 11:59:59 UTC" } };
const service = (row, fields) => ({ ...row, systemd: { ...row.systemd, ...fields } });
const recent = { ...host, incidents: [{ unit, last_at: now - 60, later_activation: true }] };

test("only a confirmed old transient with no timer becomes historical", () => {
  const result = classify(failed, host);
  assert.equal(result.category, "historical");
  assert.match(result.reason, /24 hours/);
  for (const row of [
    { ...failed, managed: true }, { ...failed, managed: undefined },
    { ...failed, timers: [{}] }, { ...failed, timers: undefined },
    { ...failed, systemd: {} }, service(failed, { Transient: undefined }),
    service(failed, { Restart: "on-failure" }),
  ]) assert.equal(classify(row, host).category, "attention");
  assert.equal(classify(failed, recent).category, "attention");
});

test("incomplete or ambiguous timing never hides a failure", () => {
  for (const value of ["", "Thu 2026-04-09 12:00:00 UTC", "Fri 2026-04-10 12:00:01 UTC",
    "Mon 2026-02-30 00:00:00 UTC", "Thu 2026-04-09 10:00:00", "Thu 2026-04-09 10:00:00 CST"]) {
    assert.equal(classify(service(failed, { ExecMainExitTimestamp: value }), host).category, "attention");
  }
  assert.equal(classify(failed, {}).category, "attention");
});

test("untimed persistent system services remain visible separately", () => {
  const daemon = service(failed, { Transient: "no" });
  assert.equal(classify(daemon, host).category, "infrastructure");
  assert.equal(classify({ ...daemon, timers: [{}] }, host).category, "attention");
  assert.equal(classify({ ...daemon, managed: true }, host).category, "attention");
});

test("only a newer, completed successful run proves service recovery", () => {
  const ok = { unit, managed: false, state: "scheduled", queue: {}, timers: [{}],
    systemd: { Result: "success", ActiveState: "inactive",
      ExecMainStartTimestamp: "Fri 2026-04-10 11:59:10 UTC",
      ExecMainExitTimestamp: "Fri 2026-04-10 11:59:20 UTC" } };
  assert.equal(classify(ok, recent).category, "recovered");
  assert.equal(classify(ok, { ...host, activity: { [unit]: { last_failure_at: now - 60 } } }).category, "recovered");
  for (const sample of [host, { ...host, incidents: [{ unit: "other.service", last_at: now - 60 }] },
    { ...host, incidents: [{ unit, last_at: now - day - 1 }] },
    { ...host, incidents: [...recent.incidents, { unit, last_at: now - 30 }] },
    { ...recent, activity: { [unit]: { last_failure_at: now - 30 } } }]) {
    assert.equal(classify(ok, sample).category, "scheduled");
  }
  for (const fields of [{ Result: "timeout" }, { ExecMainExitTimestamp: "" },
    { ExecMainStartTimestamp: "Fri 2026-04-10 11:59:00 UTC" },
    { ExecMainExitTimestamp: "Fri 2026-04-10 12:00:01 UTC" }]) {
    assert.equal(classify(service(ok, fields), recent).category, "scheduled");
  }
  assert.equal(classify({ ...ok, state: "running" }, recent).category, "running");
});

test("managed recovery requires a verified run after the latest failure", () => {
  const last_run = { started_at: now - 25, finished_at: now - 5, verification: "verified" };
  const managed = { unit, state: "scheduled", managed: true, queue: { state: "succeeded", last_run } };
  assert.equal(classify(managed, recent).category, "recovered");
  for (const change of [{ verification: "exit_only" }, { started_at: now - 61 }, { finished_at: now + 1 }]) {
    const row = { ...managed, queue: { ...managed.queue, last_run: { ...last_run, ...change } } };
    assert.equal(classify(row, recent).category, "scheduled");
  }
});

test("queue decisions keep their priority over incident history", () => {
  for (const [state, queue, stateName, category] of [
    ["idle", { state: "deferred" }, "deferred", "attention"],
    ["scheduled", { state: "failed", paused: true }, "failed", "attention"],
    ["running", { state: "uncertain" }, "uncertain", "attention"],
    ["running", { state: "starting" }, "starting", "running"],
    ["idle", { paused: true }, "paused", "waiting"],
    ["scheduled", { state: "queued" }, "queued", "waiting"],
    ["scheduled", { state: "retry_wait" }, "retry_wait", "waiting"],
    ["idle", { state: "succeeded" }, "succeeded", "idle"],
  ]) {
    const actual = classify({ ...failed, state, queue, managed: true }, recent);
    assert.deepEqual([actual.stateName, actual.category], [stateName, category]);
  }
});

test("returning a job to systemd retains history without carrying forward a stale warning", () => {
  for (const state of ["failed", "deferred", "succeeded"]) {
    const row = { ...failed, state: "scheduled", queue: { state, paused: true } };
    assert.equal(classify(row, host).stateName, "scheduled");
    assert.equal(row.queue.state, state);
  }
  for (const state of ["queued", "retry_wait", "uncertain"]) {
    assert.equal(classify({ ...failed, queue: { state } }, host).stateName, state);
  }
});

test("a system failure after a verified run reports the latest signal or exit code", () => {
  const prior = { ...failed, managed: true, queue: { state: "succeeded", reason: "receipt verified" } };
  const signal = service(prior, { ExecMainCode: "2", ExecMainStatus: "9" });
  assert.match(classify(signal, host).reason, /signal 9/);
  const exit = service(prior, { Result: "exit-code", ExecMainStatus: "1" });
  assert.match(classify(exit, host).reason, /exit code 1/);
});
