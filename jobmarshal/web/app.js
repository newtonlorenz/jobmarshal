"use strict";

const $ = (id) => document.getElementById(id);
const clock = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit" });
const calendar = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });
const labels = {
  idle: "Idle", running: "Running", starting: "Starting", failed: "Failed",
  scheduled: "Scheduled", queued: "Queued", retry_wait: "Retry waiting",
  paused: "Paused", uncertain: "Check required", succeeded: "Succeeded",
};
const priority = { attention: 0, running: 1, waiting: 2, scheduled: 3, idle: 4 };
let data = { hosts: [], ci: null, can_manage: false };
let selected = null;
let limit = 16;
let refreshTask = null;
let actionPending = false;
let message = "";

function el(tag, value = "", className) {
  const node = document.createElement(tag);
  node.textContent = value;
  if (className) node.className = className;
  return node;
}

function readTime(microseconds) {
  return Number.isFinite(microseconds) && microseconds > 0 && microseconds < 8e18
    ? new Date(microseconds / 1000)
    : null;
}

function paintTime(value, compact = false) {
  const date = readTime(value);
  if (!date) return el("span", "—", "secondary");
  const withinDay = date.toDateString() === new Date().toDateString();
  const time = el("time", (compact && withinDay ? clock : calendar).format(date), "timed");
  time.dateTime = date.toISOString();
  time.title = date.toLocaleString();
  return time;
}

function classification(row) {
  const job = row.queue;
  if (row.state === "running") return { name: job.state === "starting" ? "starting" : "running", group: "running" };
  if (job.state === "uncertain") return { name: "uncertain", group: "attention" };
  if (job.paused) return { name: "paused", group: "waiting" };
  if (job.state === "queued" || job.state === "retry_wait") return { name: job.state, group: "waiting" };
  if (row.state === "failed" || job.state === "failed") return { name: "failed", group: "attention" };
  if (job.state === "succeeded") return { name: "succeeded", group: row.state };
  return { name: row.state, group: row.state };
}

function listJobs() {
  const host = $("host").value;
  return data.hosts
    .filter((entry) => !entry.error && (!host || entry.name === host))
    .flatMap((entry) => entry.jobs.map((job) => {
      const current = classification(job);
      const triggers = job.timers.filter((timer) => readTime(timer.next)).map((timer) => timer.next);
      return { ...job, current, host: entry.name, key: entry.name + "/" + job.unit,
        next: triggers.length ? Math.min(...triggers) : null };
    }))
    .sort((a, b) => priority[a.current.group] - priority[b.current.group]
      || (a.next || Infinity) - (b.next || Infinity) || a.unit.localeCompare(b.unit));
}

function jobButton(row) {
  const button = el("button", row.unit, "job-button");
  button.type = "button";
  button.dataset.job = row.key;
  button.setAttribute("aria-expanded", String(selected === row.key));
  button.addEventListener("click", () => {
    selected = row.key;
    message = "";
    render();
    if (matchMedia("(max-width: 740px)").matches) $("detail").scrollIntoView({ block: "nearest" });
  });
  return button;
}

function drawRows(jobs) {
  const query = $("query").value.trim().toLowerCase();
  const filter = $("filter").value;
  const visible = jobs.filter((job) => {
    if (filter === "managed" && !job.managed) return false;
    if (filter && filter !== "managed" && job.current.group !== filter) return false;
    return !query || [job.unit, job.description, job.host].some((value) => value?.toLowerCase().includes(query));
  });
  $("result-count").textContent = visible.length === jobs.length ? `${jobs.length} jobs` : `${visible.length} of ${jobs.length} jobs`;
  $("rows").replaceChildren(...visible.slice(0, limit).map((job) => {
    const row = el("tr", "", job.key === selected ? "selected" : undefined);
    const name = el("td");
    name.append(jobButton(job), el("span", [job.host, job.description].filter(Boolean).join(" · "), "secondary"));
    const status = el("td");
    status.append(el("span", labels[job.current.name] || job.current.name, `state ${job.current.group}`));
    const time = el("td");
    time.append(paintTime(job.next, true));
    row.append(name, status, time);
    return row;
  }));
  if (!visible.length) {
    const row = el("tr");
    const cell = el("td", data.hosts.length ? "No jobs match this view." : "Waiting for the first host report.");
    cell.colSpan = 3;
    row.append(cell);
    $("rows").append(row);
  }
  $("more").hidden = visible.length <= limit;
}

function upcoming(jobs) {
  const next = jobs.filter((job) => readTime(job.next)?.valueOf() >= Date.now()).sort((a, b) => a.next - b.next).slice(0, 5);
  const start = Date.now();
  const interval = 600000;
  const timestamps = jobs.flatMap((job) => job.timers.map((timer) => readTime(timer.next)?.valueOf()));
  $("trigger-track").replaceChildren(...Array.from({ length: 6 }, (_, index) => {
    const from = start + index * interval;
    const count = timestamps.filter((time) => time >= from && time < from + interval).length;
    const bucket = el("span");
    bucket.title = `${count} next triggers · ${clock.format(from)} to ${clock.format(from + interval)}`;
    bucket.append(el("strong", String(count), count > 0 ? "nonzero" : undefined),
      el("small", clock.format(from)));
    return bucket;
  }));
  $("upcoming").replaceChildren(...next.map((job) => {
    const li = el("li");
    const name = el("div");
    name.append(jobButton(job), el("span", job.host, "secondary"));
    li.append(name, paintTime(job.next, true));
    return li;
  }));
  if (!next.length) $("upcoming").append(el("li", "No next trigger reported.", "secondary"));
}

function controls(job) {
  const box = el("div", "", "actions");
  if (!data.can_manage || !job.managed) return box;
  const actions = job.queue.state === "uncertain" ? [["resolve", "Requeue after inspection"]] : [["request", "Queue run"]];
  actions.push(job.queue.paused ? ["resume", "Resume"] : ["pause", "Pause"]);
  for (const [action, title] of actions) {
    const button = el("button", title);
    button.type = "button";
    button.disabled = actionPending || (
      action === "request" && ["starting", "running", "queued", "retry_wait"].includes(job.queue.state)
    );
    button.dataset.action = action;
    button.addEventListener("click", () => act(action, job));
    box.append(button);
  }
  return box;
}

function detail(job) {
  const pane = $("detail");
  pane.classList.toggle("empty", !job);
  if (!job) {
    pane.replaceChildren(el("h2", "Job details"), el("p", "Select a job to inspect its schedule and controls.", "secondary"));
    return;
  }
  const definition = el("dl");
  const term = (name, value) => {
    if (!value) return;
    const desc = el("dd");
    desc.append(value);
    definition.append(el("dt", name), desc);
  };
  term("Host", job.host);
  term("Control", job.managed ? (job.queue.paused ? "JobMarshal · paused" : "JobMarshal · automatic") : "Systemd");
  term("Cadence", job.timers.flatMap((timer) => timer.cadence.map((spec) =>
    spec.kind === "OnCalendar" ? spec.value : `${spec.value} · ${({
      OnBoot: "after boot", OnStartup: "after startup", OnActive: "after timer activation",
      OnUnitActive: "after job start", OnUnitInactive: "after job exit",
    })[spec.kind] || spec.kind}`)).join(" / "));
  if (job.timers.length) {
    const last = job.timers.filter((timer) => readTime(timer.last)).map((timer) => timer.last);
    term("Last trigger", paintTime(last.length ? Math.max(...last) : null));
    term("Next trigger", paintTime(job.next));
  }
  term("Last exit", job.systemd.ExecMainExitTimestamp);
  term("Result", job.systemd.Result === "success" && !job.systemd.ExecMainExitTimestamp ? null : job.systemd.Result);
  if (job.queue.paused) term("Queue", "Paused for future starts");
  else term("Queue", job.queue.reason?.split("; ").join(" · "));
  if (job.queue.last_run) {
    const run = job.queue.last_run;
    term("Queue wait", `${run.wait_seconds} s before dispatch`);
    if (run.duration_seconds !== null) term("Run time", `${run.duration_seconds} s`);
  }
  if (job.policy) {
    const p = job.policy;
    const gates = [];
    if (p.min_available_mib) gates.push(`${p.min_available_mib} MiB available`);
    if (p.max_memory_full_avg60 !== null) gates.push(`Memory pressure at most ${p.max_memory_full_avg60}%`);
    if (p.locks.length) gates.push(`${p.locks.length} shared lock${p.locks.length === 1 ? "" : "s"} clear`);
    if (p.block_units.length) gates.push(`${p.block_units.length} protected units idle`);
    if (Object.keys(p.reserve_before || {}).length) gates.push("Time reserved for upcoming jobs");
    if (Object.keys(p.min_free_mib).length) gates.push("Disk headroom");
    term("Admission", gates.join(" · "));
    term("Retry", p.max_attempts > 1 ? `Up to ${p.max_attempts} attempts · exits ${p.retry_exit_codes.join(", ")}` : "Automatic retries off");
  }
  const notice = el("p", message, message.startsWith("Could not") ? "notice" : "secondary");
  notice.setAttribute("role", "status");
  pane.replaceChildren(el("h2", job.unit), el("p", job.description || "", "secondary"),
    definition, controls(job), notice);
}

function ciPanel() {
  const ci = data.ci;
  $("ci").hidden = !ci;
  if (!ci) return;
  $("repo").textContent = ci.repository;
  $("runs").replaceChildren(...(ci.runs || []).slice(0, 8).map((run) => {
    const line = el("li");
    const title = el("div");
    const caption = [run.workflowName, run.headBranch].filter(Boolean).join(" · ");
    let link;
    try {
      const url = new URL(run.url);
      if (url.protocol === "https:" && url.hostname === "github.com") {
        link = el("a", caption);
        link.href = url.href;
      }
    } catch { /* Missing or unsupported URLs leave a plain label. */ }
    title.append(link || el("span", caption), el("span", run.headSha?.slice(0, 7) || "", "secondary"));
    const state = run.conclusion || run.status;
    line.append(title, el("span", state.replaceAll("_", " "),
      `state ${state === "failure" ? "attention" : state === "in_progress" ? "running" : "idle"}`));
    return line;
  }));
  if (ci.error || !ci.runs?.length) $("runs").append(el("li", ci.error || "No recent runs.", "secondary"));
}

function render() {
  const focus = document.activeElement?.dataset;
  const jobs = listJobs();
  for (const state of ["running", "waiting", "attention", "scheduled"]) {
    $(state).textContent = data.hosts.length ? String(jobs.filter((job) => job.current.group === state).length) : "—";
  }
  $("host-errors").replaceChildren(...data.hosts.filter((host) => host.error).map(
    (host) => el("p", `${host.name} · ${host.error}`, "notice")
  ));
  $("access").textContent = data.hosts.length ? (data.can_manage ? "Manage mode" : "Read only") : "";
  drawRows(jobs);
  upcoming(jobs);
  detail(jobs.find((job) => job.key === selected));
  ciPanel();
  // Refresh replaces the table; keep keyboard focus on the same row or action.
  if (focus?.job) [...$("rows").querySelectorAll("button")].find((button) => button.dataset.job === focus.job)?.focus();
  if (focus?.action) [...$("detail").querySelectorAll("button")].find((button) => button.dataset.action === focus.action)?.focus();
}

function refresh() {
  if (!refreshTask) refreshTask = loadOverview().finally(() => { refreshTask = null; });
  return refreshTask;
}

async function loadOverview() {
  $("refresh").disabled = true;
  try {
    const response = await fetch("/api/overview");
    if (!response.ok) throw new Error("Cannot read the dashboard");
    data = await response.json();
    const previous = $("host").value;
    $("host").replaceChildren(new Option("All hosts", ""), ...data.hosts.map((host) => new Option(host.name, host.name)));
    if (data.hosts.some((host) => host.name === previous)) $("host").value = previous;
    const live = data.hosts.filter((host) => !host.error).length;
    $("freshness").textContent = live
      ? `${live} of ${data.hosts.length} hosts · Checked ${clock.format(new Date())}`
      : "No hosts reporting";
    render();
  } catch {
    $("freshness").textContent = "Refresh failed · showing the last report";
  } finally {
    $("refresh").disabled = false;
  }
}

async function act(action, job) {
  if (actionPending) return;
  if (action === "resolve" && !window.confirm("Requeue this job after checking its previous run in the journal?")) return;
  actionPending = true;
  message = "";
  detail(job);
  try {
    const response = await fetch("/api/action", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-JobMarshal-Token": data.token },
      body: JSON.stringify({ action, host: job.host, unit: job.unit }),
    });
    const output = await response.json();
    if (!response.ok) throw new Error(output.error);
    message = ({ pause: "Future starts paused.", resume: "Automatic admission resumed." })[action]
      || "Request queued. Admission rules still apply.";
  } catch (error) {
    message = `Could not update the job. ${error.message}`;
  } finally {
    actionPending = false;
    if (refreshTask) await refreshTask;
    await refresh();
    render();
  }
}

for (const name of ["query", "host", "filter"]) {
  $(name).addEventListener(name === "query" ? "input" : "change", () => { limit = 16; render(); });
}
$("more").addEventListener("click", () => { limit += 16; render(); });
$("refresh").addEventListener("click", refresh);
render();
refresh();
setInterval(refresh, 20000);
