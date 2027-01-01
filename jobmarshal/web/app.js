"use strict";

const $ = id => document.getElementById(id);
const tabs = [...document.querySelectorAll("nav a")];
const clock = new Intl.DateTimeFormat("en-GB", { hour: "2-digit", minute: "2-digit" });
const calendar = new Intl.DateTimeFormat("en-GB", { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });
const labels = {
  idle: "Idle", running: "Running", starting: "Starting", failed: "Failed",
  scheduled: "Scheduled", queued: "Queued", retry_wait: "Retry pending", deferred: "Deferred",
  paused: "Paused", uncertain: "Check required", succeeded: "Succeeded", attention: "Needs attention",
  waiting: "Waiting", hold: "Hold", eligible: "Eligible", busy: "Busy",
};
const priority = { attention: 0, running: 1, waiting: 2, scheduled: 3, idle: 4 };
let data = { hosts: [], ci: null, can_manage: false };
let selected, refreshTask, actionPending, refreshedAt;
let failed = false;
const limits = new Map();
let horizon = 60;

function el(tag, value = "", className) {
  const node = document.createElement(tag);
  node.textContent = value;
  if (className) node.className = className;
  return node;
}

function group(className, ...children) {
  const node = el("div", "", className);
  node.append(...children.filter(Boolean));
  return node;
}

function button(label, fn, className) {
  const node = el("button", label, className);
  node.type = "button";
  node.addEventListener("click", fn);
  return node;
}

function panel(title, ...children) {
  const section = el("section", "", "panel");
  section.append(el("h2", title), ...children.filter(Boolean));
  return section;
}

const muted = value => el("span", value, "secondary");
const empty = text => el("p", text, "empty");
const readable = value => String(value ?? "").replaceAll("_", " ");
const finite = value => Number.isFinite(value) ? value : "Unknown";
const memory = mib => Number.isFinite(mib) ? (mib >= 1024 ? `${(mib / 1024).toFixed(1)} GiB` : `${mib} MiB`) : "Unknown";
const duration = s => !Number.isFinite(s) ? "Unknown" : s < 60 ? `${s}s` :
  s < 3600 ? `${Math.floor(s / 60)}m ${s % 60}s` : `${Math.floor(s / 3600)}h ${Math.floor(s / 60) % 60}m`;

// Timer readings are microseconds. Queue and incident timestamps are seconds.
function timerMs(value) {
  return Number.isFinite(value) && value > 0 && value < 8e18 ? value / 1000 : null;
}

function stamp(ms, compact = false) {
  const date = new Date(ms);
  if (!ms || !Number.isFinite(date.valueOf())) return muted("Unknown");
  const withinDay = date.toDateString() === new Date().toDateString();
  const time = el("time", (compact && withinDay ? clock : calendar).format(date));
  time.dateTime = date.toISOString();
  time.title = date.toLocaleString();
  return time;
}

function facts(entries) {
  const list = el("dl");
  for (const [label, value] of entries) {
    if (value == null || value === "") continue;
    const desc = el("dd");
    desc.append(value instanceof Node ? value : String(value));
    list.append(el("dt", label), desc);
  }
  return list;
}

function classification(row) {
  const job = row.queue;
  if (job.state === "uncertain") return ["uncertain", "attention"];
  if (row.state === "running") return [job.state === "starting" ? "starting" : "running", "running"];
  if (job.state === "failed") return ["failed", "attention"];
  if (job.state === "deferred") return ["deferred", "attention"];
  if (job.paused) return ["paused", "waiting"];
  if (["queued", "retry_wait"].includes(job.state)) return [job.state, "waiting"];
  if (row.state === "failed") return ["failed", "attention"];
  return [job.state === "succeeded" ? "succeeded" : row.state, row.state];
}

function listJobs(hosts) {
  return hosts.flatMap(host => host.jobs.map(job => {
    const [stateName, category] = classification(job);
    const triggers = job.timers.map(timer => timerMs(timer.next)).filter(Boolean);
    return { ...job, stateName, category, host: host.name, key: host.name + "/" + job.unit,
      samples: host.shadow_summary?.[job.unit], next: triggers.length ? Math.min(...triggers) : null };
  })).sort((a, b) => priority[a.category] - priority[b.category]
    || (a.next || Infinity) - (b.next || Infinity) || a.unit.localeCompare(b.unit));
}

function jobButton(job) {
  const node = button(job.unit, () => {
    selected = job.key;
    $("message").textContent = "";
    detail(job);
    $("inspector").showModal();
    updateFreshness();
    $("inspector").scrollTop = 0;
  }, "job-button");
  node.dataset.job = job.key;
  node.setAttribute("aria-haspopup", "dialog");
  return node;
}

function row(title, caption, status, extra) {
  return group("row", group("identity", title, caption && muted(caption)), status, extra);
}

function state(label, tone) {
  return el("span", label, `state ${tone}`);
}

// Build only the visible rows. Keep each section's expansion across automatic refreshes.
function appendRows(parent, items, key, label, draw) {
  const count = limits.get(key) || 30;
  for (const item of items.slice(0, count)) parent.append(draw(item));
  if (items.length <= count) return;
  const more = button(`Show more ${label} · ${count} of ${items.length}`, () => {
    limits.set(key, count + 30);
    render();
  }, "more");
  more.dataset.more = key;
  parent.append(more);
}

function showJobs(filter) {
  $("query").value = "";
  $("filter").value = filter;
  limits.delete("jobs");
  location.hash = "jobs";
}

function summary(jobs, available) {
  return group("summary", ...["running", "waiting", "attention", "scheduled"].map(key => {
    const count = jobs.filter(j => j.category === key).length;
    const cell = button("", () => showJobs(key));
    cell.append(state(labels[key], key), el("strong", available ? count : "—"));
    cell.disabled = !available;
    return cell;
  }));
}

function jobRow(job, full = false) {
  const caption = [job.host, job.managed ? "Managed" : job.shadow ? "Shadow" : null,
    full ? job.description : job.queue.reason || job.description].filter(Boolean).join(" · ");
  const line = row(jobButton(job), caption, state(labels[job.stateName], job.category),
    full && (job.next ? group("next", muted("Next"), stamp(job.next, true)) : muted("")));
  if (full) line.classList.add("inventory");
  return line;
}

function inventory(jobs) {
  const query = $("query").value.trim().toLowerCase();
  const filter = $("filter").value;
  const visible = jobs.filter(job => {
    const match = !filter || (filter === "managed" && job.managed) ||
      (filter === "shadow" && !job.managed && job.shadow) || job.category === filter;
    return match && [job.unit, job.description, job.host].some(value => value?.toLowerCase().includes(query));
  });
  const result = panel(`${visible.length} of ${jobs.length} jobs`);
  if (!visible.length) result.append(empty("No jobs match this view."));
  appendRows(result, visible, "jobs", "jobs", job => jobRow(job, true));
  return result;
}

function runs() {
  const ci = data.ci;
  if (!ci) return null;
  const list = panel("GitHub Actions", muted(ci.repository));
  if (ci.error || !ci.runs?.length) list.append(empty(ci.error || "No recent runs."));
  for (const run of ci.runs || []) {
    const caption = [run.workflowName, run.headBranch].filter(Boolean).join(" · ");
    let link;
    try {
      const url = new URL(run.url);
      if (url.protocol === "https:" && url.hostname === "github.com") {
        link = el("a", caption);
        link.href = url.href;
        link.rel = "noreferrer";
        link.target = "_blank";
      }
    } catch { /* Missing or unsupported URLs leave a plain label. */ }
    const result = run.conclusion || run.status;
    const tone = ["failure", "timed_out"].includes(result) ? "attention" :
      result === "in_progress" ? "running" : result === "queued" ? "waiting" : "idle";
    list.append(row(link || el("span", caption), [run.headSha?.slice(0, 7), run.event].filter(Boolean).join(" · "),
      state(readable(result), tone)));
  }
  return list;
}

function scheduled(jobs) {
  const now = Date.now();
  return jobs.flatMap(job => job.timers.map(timer => ({ job, timer, at: timerMs(timer.next) })))
    .filter(item => item.at >= now).sort((a, b) => a.at - b.at);
}

function svg(tag, attributes) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  return node;
}

function histogram(schedule) {
  const chart = group("histogram");
  const start = Date.now();
  const counts = Array(6).fill(0);
  for (const { at } of schedule) {
    const index = Math.floor((at - start) / 600000);
    if (index >= 0 && index < counts.length) counts[index]++;
  }
  const max = Math.max(1, ...counts);
  counts.forEach((count, i) => {
    const graphic = svg("svg", { viewBox: "0 0 36 42", "aria-hidden": true, preserveAspectRatio: "none" });
    const h = Math.max(1, count * 42 / max);
    graphic.append(svg("rect", { width: 36, height: h, y: 42 - h, class: count ? "bar" : "tick" }));
    const column = group("column", el("strong", count), graphic, muted(clock.format(start + i * 600000)));
    column.title = `${count} next triggers in ten minutes`;
    chart.append(column);
  });
  return chart;
}

function overview(jobs, hosts) {
  const managed = jobs.filter(job => job.managed);
  const attention = jobs.filter(job => job.category === "attention");
  const schedule = scheduled(jobs);
  const next = panel("Next hour", histogram(schedule), muted("Next known triggers in ten-minute intervals"));
  const hour = schedule.filter(item => item.at < Date.now() + 3600000);
  for (const item of hour.slice(0, 5)) next.append(row(jobButton(item.job), item.job.host, stamp(item.at, true)));
  if (!hour.length) next.append(empty("No known triggers in the next hour."));
  const link = el("a", "View timeline →", "more");
  link.href = "#timeline";
  next.append(link);
  function shortlist(title, filter, items, message) {
    return panel(title, ...items.slice(0, 5).map(j => jobRow(j)), !items.length && empty(message),
      items.length > 5 && button(`View all ${items.length} jobs`, () => showJobs(filter), "more"));
  }
  return group("stack", summary(jobs, hosts.length),
    group("split", group("stack",
      shortlist("Needs attention", "attention", attention, "No jobs flagged for attention."),
      shortlist("Managed jobs", "managed", managed, "No managed jobs reported."),
      panel("Hosts", ...hosts.map(h => row(el("strong", h.name),
        `${memory(h.resources.available_mib)} available · ${h.jobs.length} jobs`, stamp(h.checked_at * 1000, true))))),
    next), runs());
}

function timeline(jobs) {
  const start = Date.now();
  const windowMs = horizon * 60000;
  const upcoming = scheduled(jobs).filter(item => item.at < start + windowMs);
  const periods = [60, 360, 1440].map(minutes => {
    const node = button(minutes === 60 ? "1 hour" : `${minutes / 60} hours`, () => {
      horizon = minutes;
      render();
    });
    node.setAttribute("aria-pressed", String(horizon === minutes));
    return node;
  });
  const list = panel("Upcoming triggers", group("periods", ...periods),
    muted("Each marker shows a timer’s next trigger in local time. A bar uses the last measured runtime. Schedules can move."));
  const ticks = Array.from({ length: 5 }, (_, i) => muted(clock.format(start + windowMs * i / 4)));
  if (upcoming.length) list.append(group("track-row", muted(""), group("scale", ...ticks)));
  else list.append(empty("No known triggers in this period."));
  const endByHost = new Map();
  appendRows(list, upcoming, "timeline", "triggers", ({ job, timer, at }) => {
    const recorded = job.queue.last_run?.duration_seconds;
    const runtime = Number.isFinite(recorded) && recorded > 0 ? recorded : null;
    const graph = svg("svg", { viewBox: "0 0 1000 28", preserveAspectRatio: "none", "aria-hidden": true });
    for (const x of [0, 250, 500, 750, 999]) graph.append(svg("rect", { x, width: 2, height: 28, class: "tick" }));
    const x = Math.min(994, Math.max(0, (at - start) / windowMs * 1000));
    const overlap = at < (endByHost.get(job.host) || 0);
    if (runtime) {
      graph.append(svg("rect", { x, y: 7, width: runtime * 1000000 / windowMs, height: 14, class: "estimate" }));
      endByHost.set(job.host, Math.max(endByHost.get(job.host) || 0, at + runtime * 1000));
    }
    graph.append(svg("rect", { x, y: 3, width: 6, height: 22, class: overlap ? "overlap" : "bar" }));
    const when = group("when", stamp(at), muted(job.host), runtime && muted(`Last run ${duration(runtime)}`));
    const label = group("identity", jobButton(job), when,
      overlap && el("span", "Possible overlap on this host", "waiting"));
    const line = group("track-row", label, graph);
    line.title = timer.unit;
    return line;
  });
  const events = jobs.flatMap(job => (job.queue.events || []).map(event => ({ job, event })))
    .sort((a, b) => b.event.at - a.event.at || b.event.sequence - a.event.sequence);
  const history = panel("Recent queue events");
  for (const { job, event } of events.slice(0, 50)) {
    history.append(row(jobButton(job), [job.host, eventLabel(event), event.reason].filter(Boolean).join(" · "),
      stamp(event.at * 1000)));
  }
  if (!events.length) history.append(empty("No queue events reported."));
  return group("stack", list, history);
}

function infrastructure(hosts) {
  return group("hosts", ...hosts.map(host => {
    const r = host.resources;
    const locks = Object.entries(r.locks || {});
    const disks = Object.entries(r.disks_mib || {});
    const pressure = r.memory_full_avg60;
    const managed = host.jobs.filter(job => job.managed);
    const busy = managed.filter(job => job.state === "running").length;
    return panel(host.name, group("checked", muted("Host checked"), stamp(host.checked_at * 1000)),
      facts([
        ["Managed runs", `${busy} running · ${managed.length} managed`],
        ["Parallel limit", host.max_parallel],
        ["Available memory", memory(r.available_mib)],
        ["Memory pressure", Number.isFinite(pressure) ? `${pressure}% full stalls over 60s` : "Unknown"],
        ["I/O pressure", Number.isFinite(r.io_full_avg60) ? `${r.io_full_avg60}% full stalls over 60s` : "Unknown"],
        ["CPU pressure", Number.isFinite(r.cpu_some_avg60) ? `${r.cpu_some_avg60}% some stalls over 60s` : "Unknown"],
        ["Free swap", memory(r.swap_free_mib)],
        ["CPUs", finite(r.cpu_count)],
        ["Load · 1 min", finite(r.load1)],
      ]),
      el("h3", "Free disk space"),
      disks.length ? facts(disks.map(([path, mib]) => [path, memory(mib)])) : muted("No paths monitored."),
      el("h3", "Shared locks"),
      locks.length ? facts(locks.map(([path, lock]) => [path, !lock ? "Unknown" :
        lock.held ? state(`Held · PID ${lock.pid}`, "waiting") : "Free"])) : muted("No locks monitored."));
  }));
}

function reliability(jobs) {
  const days = new Map();
  for (const job of jobs.filter(j => j.managed)) {
    for (const [day, bucket] of Object.entries(job.queue.daily || {})) {
      if (!bucket.requests) continue;
      const stats = days.get(day) || { requests: 0, succeeded: 0, verified: 0, first_attempt_successes: 0 };
      for (const key of Object.keys(stats)) stats[key] += bucket[key] || 0;
      days.set(day, stats);
    }
  }
  const chart = panel("Managed job success", muted("By UTC request date, including outstanding requests. Only dates with recorded requests are shown."));
  for (const day of [...days.keys()].sort().reverse().slice(0, 7)) {
    const stats = days.get(day);
    const rate = stats.succeeded / stats.requests;
    const bar = svg("svg", { viewBox: "0 0 100 4", preserveAspectRatio: "none", "aria-hidden": true });
    bar.append(svg("rect", { width: 100, height: 4, class: "tick" }),
      svg("rect", { width: Math.min(100, 100 * rate), height: 4, class: "bar" }));
    const counts = `${stats.succeeded} of ${stats.requests} succeeded · ${stats.first_attempt_successes} first try · ${stats.verified} verified`;
    chart.append(group("trend", el("span", day), bar, el("strong", `${(100 * rate).toFixed(1)}%`), muted(counts)));
  }
  if (!days.size) chart.append(empty("No dated request counts reported yet."));
  return chart;
}

function intelligence(hosts, jobs) {
  const byKey = new Map(jobs.map(job => [job.key, job]));
  const incidents = panel("Recorded failures");
  const shadows = panel("Admission forecast", muted("Managed jobs use the current rules. Shadow jobs simulate the proposed rules and keep their existing timers."));
  const suggestions = jobs.filter(j => j.shadow);
  appendRows(shadows, suggestions, "forecast", "forecasts", job => {
    const { decision, reasons } = job.shadow;
    const mode = job.managed ? "Managed" : "Shadow";
    return row(jobButton(job), [job.host, mode, ...(reasons || [])].join(" · "),
      state(labels[decision] || readable(decision), decision === "hold" ? "waiting" : "idle"));
  });
  if (!suggestions.length) shadows.append(empty("No shadow policies reported."));
  for (const host of hosts) {
    const journal = host.journal;
    if (journal) {
      const flags = [journal.unavailable?.length && `Unavailable: ${journal.unavailable.join(", ")}`,
        journal.truncated?.length && `Truncated: ${journal.truncated.join(", ")}`,
        journal.invalid && `${journal.invalid} unreadable records`].filter(Boolean);
      incidents.append(group("when", el("strong", host.name), muted(`Journal · ${journal.coverage}`),
        stamp(journal.window_start * 1000), muted("to"), stamp(journal.window_end * 1000)));
      if (flags.length) incidents.append(el("p", flags.join(" · "), "waiting"));
    }
    if (!host.incidents?.length) {
      incidents.append(empty(`${host.name} · ${host.incidents && journal?.coverage !== "unknown" && !journal?.unavailable?.includes("failures") ? "No failures in available records" : "Failure history unavailable"}`));
      continue;
    }
    appendRows(incidents, host.incidents, "incidents/" + host.name, `${host.name} failures`, incident => {
      const job = byKey.get(host.name + "/" + incident.unit);
      const note = group("when", muted(host.name), muted(readable(incident.result)), stamp(incident.last_at * 1000));
      const title = job ? jobButton(job) : el("strong", incident.unit);
      const extra = incident.later_activation && muted("Later activation recorded");
      return group("row", group("identity", title, note, extra, incident.guidance && muted(incident.guidance)),
        state(`× ${incident.count}`, "attention"));
    });
  }
  const improvements = panel("Improvements", muted("Based on finished runs on each host. Nothing changes until someone acts."));
  for (const host of hosts) {
    appendRows(improvements, host.recommendations || [], "improve/" + host.name, `${host.name} recommendations`, item => {
      const job = byKey.get(host.name + "/" + item.unit);
      return row(job ? jobButton(job) : el("strong", item.unit || host.name),
        [host.name, item.message, `${item.sample} runs`].join(" · "), readable(item.kind));
    });
    const trials = [...Object.values(host.trials?.current || {}), ...(host.trials?.recent || []).slice().reverse()];
    appendRows(improvements, trials, "trials/" + host.name, `${host.name} policy trials`, trial => {
      const job = byKey.get(host.name + "/" + trial.unit);
      const change = Object.entries(trial.patch || {}).map(([key, value]) => `${readable(key)} ${JSON.stringify(value)}`).join(", ");
      return row(job ? jobButton(job) : el("strong", trial.unit),
        [host.name, change, trial.outcome || trial.reason].filter(Boolean).join(" · "), `Trial ${readable(trial.status)}`);
    });
  }
  if (!hosts.some(h => h.recommendations?.length || h.trials?.recent?.length || Object.keys(h.trials?.current || {}).length)) {
    improvements.append(empty("No recommendations from the recorded runs."));
  }
  const records = jobs.filter(job => job.queue.last_run);
  const timings = panel("Last measured runs");
  appendRows(timings, records, "measurements", "runs", job => {
    const run = job.queue.last_run;
    const detail = `${job.host} · ${readable(run.verification || run.result || "Unknown result")} · Wait ${duration(run.wait_seconds)} · Runtime ${duration(run.duration_seconds)} · Attempt ${finite(run.attempt)}`;
    return row(jobButton(job), detail, stamp(run.finished_at * 1000));
  });
  if (!records.length) timings.append(empty("No completed runs measured yet."));
  return group("split", group("stack", reliability(jobs), improvements, incidents, timings), shadows);
}

function agents(hosts, jobs) {
  const byKey = new Map(jobs.map(job => [job.key, job]));
  const reports = hosts.map(host => {
    const report = panel(host.name, group("checked", muted("Host checked"), stamp(host.checked_at * 1000)));
    const advice = host.advice;
    if (!advice || !Array.isArray(advice.issues)) {
      report.append(empty("Agent assessment unavailable."));
      return report;
    }
    if (advice.health?.length) {
      report.append(el("h3", "Application checks"));
      appendRows(report, advice.health, "health/" + host.name, `${host.name} checks`, item => {
        const job = byKey.get(host.name + "/" + item.unit);
        return row(job ? jobButton(job) : el("strong", item.unit), item.key, readable(item.state));
      });
    }
    report.append(el("h3", "Investigate"));
    if (!advice.issues.length) report.append(muted("No intervention indicated."));
    appendRows(report, advice.issues, "issues/" + host.name, `${host.name} issues`, issue => {
      const job = byKey.get(host.name + "/" + issue.unit);
      return row(job ? jobButton(job) : el("strong", issue.unit), [readable(issue.problem), issue.key, issue.guidance].filter(Boolean).join(" · "));
    });
    if (advice.decisions?.length) report.append(el("h3", "Guidance"));
    appendRows(report, advice.decisions || [], "guidance/" + host.name, `${host.name} decisions`, item => {
      const job = byKey.get(host.name + "/" + item.unit);
      return group("entry", job ? jobButton(job) : el("strong", item.unit),
        el("p", item.guidance || readable(item.action)),
        muted([readable(item.action), item.sequence != null && `Event ${item.sequence}`, item.reason].filter(Boolean).join(" · ")));
    });
    return report;
  });
  const ci = data.ci;
  const advice = panel("CI guidance");
  if (ci) {
    if (ci.error || !ci.advice?.length) advice.append(empty(ci.error || "No GitHub Actions advice reported."));
    for (const item of ci.advice || []) {
      advice.append(row(el("strong", `Run ${item.id}`), item.reason, readable(item.action)));
    }
  }
  return group("stack", group("hosts", ...reports), ci && advice);
}

// Overview requests can finish long after the first host was sampled.
function staleHost(host) {
  return !Number.isFinite(host?.checked_at) || Math.abs(Date.now() - host.checked_at * 1000) > 60000;
}

function stale(name) {
  return failed || !refreshedAt || Date.now() - refreshedAt > 60000 ||
    staleHost(data.hosts.find(host => host.name === name && !host.error));
}

function controls(job) {
  const box = group("actions");
  if (!data.can_manage || !job.managed) return null;
  if (data.allowed_units?.length && !data.allowed_units.includes(`${job.host}/${job.unit}`)) return null;
  const actions = job.queue.state === "uncertain" ? [["resolve", "Requeue after inspection"]] : [["request", "Queue run"]];
  actions.push(job.queue.paused ? ["resume", "Resume"] : ["pause", "Pause"]);
  for (const [action, title] of actions) {
    if (data.allowed_actions && !data.allowed_actions.includes(action)) continue;
    if (action === "resolve" && !job.queue.resolution_id) continue;
    const node = button(title, () => act(action, job));
    const inFlight = job.state === "running" || ["starting", "running", "queued", "retry_wait"].includes(job.queue.state);
    node.disabled = actionPending || stale(job.host) || (["request", "resolve"].includes(action) && inFlight);
    node.dataset.action = action;
    box.append(node);
  }
  return box;
}

function detail(job) {
  const pane = $("detail");
  if (!job) {
    pane.replaceChildren(empty("This job is no longer in the host report."));
    return;
  }
  $("job-name").textContent = job.unit;
  const q = job.queue;
  const p = job.policy;
  const run = q.last_run;
  const mode = job.managed ? (q.paused ? "Future starts paused" : "JobMarshal · automatic") :
    job.shadow ? "Systemd · shadow policy" : "Systemd";
  const summary = facts([
    ["Host", job.host], ["State", state(labels[job.stateName], job.category)], ["Control", mode],
    ["Queue", q.reason], ["Retry at", q.retry_at && stamp(q.retry_at * 1000)],
    ["Last exit", job.systemd.ExecMainExitTimestamp],
    ["Systemd result", job.systemd.ExecMainExitTimestamp || job.systemd.Result !== "success" ? job.systemd.Result : null],
    ["Queue wait", run && duration(run.wait_seconds)], ["Run time", run && duration(run.duration_seconds)],
    ["Last attempt", run?.attempt], ["Last exit code", run?.exit_status],
    ["Outcome", readable(run?.classification)], ["Verification", readable(run?.verification)],
    ["Peak memory", run?.peak_mib && memory(run.peak_mib)], ["Last batch", run?.batch_size],
    ["Next batch", p?.batch && q.batch_size], ["Consecutive failures", q.consecutive_failures],
    ["Cooldown ends", q.cooldown_until > Date.now() / 1000 ? stamp(q.cooldown_until * 1000) : null],
  ]);
  pane.replaceChildren(el("p", job.description || "", "secondary"), summary);
  const actions = controls(job);
  if (actions) pane.append(actions);
  for (const timer of job.timers) {
    const cadence = timer.cadence.map(spec => spec.kind === "OnCalendar" ? spec.value :
      `${spec.value} ${({
        OnBoot: "after boot", OnStartup: "after startup", OnActive: "after timer activation",
        OnUnitActive: "after target start", OnUnitInactive: "after target exit",
      })[spec.kind] || spec.kind}`).join(" / ");
    pane.append(el("h3", timer.unit), facts([
      ["Target", timer.target], ["Cadence", cadence], ["Random delay", timer.jitter],
      ["Last trigger", stamp(timerMs(timer.last))], ["Next trigger", stamp(timerMs(timer.next))],
    ]));
  }
  if (p) {
    const entries = (obj, format) => Object.entries(obj || {}).map(([name, value]) => `${name} · ${format(value)}`).join(", ");
    pane.append(el("h3", "Admission rules"), facts([
      ["Lane", p.lane], ["Priority", p.priority],
      ["Recurrence", p.after_completion_seconds ? `${duration(p.after_completion_seconds)} after completion` : p.after_start_seconds ? `${duration(p.after_start_seconds)} after start` : null],
      ["CPU slots", p.cpu_slots || null], ["Max load per CPU", p.max_load_per_cpu],
      ["Memory budget", p.memory_mib ? memory(p.memory_mib) : null],
      ["Batch bounds", p.batch && `${p.batch.min}–${p.batch.max} · target ${duration(p.batch.target_seconds)}`],
      ["Free memory", p.min_available_mib ? memory(p.min_available_mib) : null],
      ["Memory pressure", p.max_memory_full_avg60 != null ? `At most ${p.max_memory_full_avg60}%` : null],
      ["I/O pressure", p.max_io_full_avg60 != null ? `At most ${p.max_io_full_avg60}%` : null],
      ["CPU pressure", p.max_cpu_some_avg60 != null ? `At most ${p.max_cpu_some_avg60}%` : null],
      ["Minimum free swap", p.min_swap_free_mib ? memory(p.min_swap_free_mib) : null],
      ["Output age limit", p.freshness_seconds ? duration(p.freshness_seconds) : null],
      ["Free disk", entries(p.min_free_mib, memory)], ["Locks", p.locks?.join(", ")],
      ["Wait for idle", p.block_units?.join(", ")], ["Dependencies", entries(p.depends_on, duration)],
      ["Reserve before", entries(p.reserve_before, duration)],
      ["Receipt", p.receipt?.path && `${p.receipt.path} · at least ${p.receipt.min_bytes ?? 1} bytes`],
      ["Receipt fields", p.receipt?.json_equals && Object.keys(p.receipt.json_equals).join(", ")],
      ["Deferred exits", p.deferred_exit_codes?.join(", ")],
      ["Cooldown", p.failure_threshold ? `${duration(p.cooldown_seconds)} after ${p.failure_threshold} failures` : null],
      ["Retry", p.max_attempts > 1 ? `Up to ${p.max_attempts} attempts · exits ${p.retry_exit_codes.join(", ")}` : "Automatic retries off"],
    ]));
  }
  if (job.shadow) {
    const samples = job.samples;
    pane.append(el("h3", job.managed ? "Admission forecast" : "Shadow policy"),
      el("p", [readable(job.shadow.decision), ...(job.shadow.reasons || [])].join(" · ")),
      facts([
        ["If only this job transfers", job.shadow.single_handover &&
          [readable(job.shadow.single_handover.decision), ...(job.shadow.single_handover.reasons || [])].join(" · ")],
        ["If all jobs request a start", job.shadow.simultaneous &&
          [readable(job.shadow.simultaneous.decision), ...(job.shadow.simultaneous.reasons || [])].join(" · ")],
        ["Predicted memory", job.shadow.predicted_mib ? memory(job.shadow.predicted_mib) : null],
        ["Recent maximum", job.shadow.recent_max_seconds != null ? duration(job.shadow.recent_max_seconds) : null],
        ["Samples since", samples && stamp(samples.since * 1000)],
        ["Observed states", samples && `${samples.eligible || 0} eligible · ${samples.hold || 0} held · ${samples.busy || 0} busy`],
      ]));
  }
  if (q.events?.length) {
    pane.append(el("h3", "Queue history"));
    for (const event of [...q.events].reverse()) {
      pane.append(row(el("strong", eventLabel(event)), event.reason, stamp(event.at * 1000)));
    }
  }
}

function eventLabel(event) {
  return event.coalesced ? "Request merged" : readable(event.state);
}

function updateFreshness() {
  const age = refreshedAt && (Date.now() - refreshedAt) / 1000;
  if ($("inspector").open) {
    const locked = stale(selected?.split("/")[0]);
    const actions = $("detail").querySelectorAll("[data-action]");
    if (locked) actions.forEach(node => { node.disabled = true; });
    $("locked").hidden = !locked || !actions.length;
  }
  const live = data.hosts.filter(h => !h.error && !staleHost(h)).length;
  const message = $("freshness");
  message.classList.toggle("notice", Boolean(failed || age > 60 || live < data.hosts.length));
  if (!refreshedAt) message.textContent = failed ? "Cannot load reports" : "Connecting to hosts…";
  else {
    const prefix = failed ? "Refresh failed" : age > 60 ? "Stale report" : `${live} of ${data.hosts.length} hosts`;
    message.textContent = `${prefix} · Fetched ${clock.format(refreshedAt)}`;
  }
}

function render() {
  const focus = document.activeElement;
  const tab = tabs.find(a => a.hash === location.hash) || tabs[0];
  const view = tab.hash.slice(1);
  for (const link of tabs) {
    if (link === tab) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  $("heading").textContent = tab.textContent;
  document.title = `JobMarshal · ${tab.textContent}`;
  $("access").textContent = refreshedAt ? (data.can_manage ? "Manage mode" : "Read only") : "";
  $("filters").hidden = view !== "jobs";
  const hosts = data.hosts.filter(h => !$("host").value || h.name === $("host").value);
  $("host-errors").replaceChildren(...hosts.filter(h => h.error || staleHost(h)).map(h =>
    el("p", `${h.name} · ${h.error || "Stale host report. Check the host clock and connection."}`, "notice")));
  const live = hosts.filter(h => !h.error);
  const jobs = listJobs(live);
  const views = { overview, jobs: inventory, timeline, infrastructure: () => infrastructure(live),
    intelligence: () => intelligence(live, jobs), agents: () => agents(live, jobs) };
  const page = live.length ? views[view](jobs, live) : group("stack",
    empty(refreshedAt ? "No host reports available." : "Waiting for host reports…"), view === "overview" && runs(), view === "agents" && data.ci && agents([], []));
  $("content").replaceChildren(page);
  if ($("inspector").open) detail(jobs.find(j => j.key === selected));
  if (focus?.dataset.action) {
    [...$("detail").querySelectorAll("button")].find(b => b.dataset.action === focus.dataset.action)?.focus({ preventScroll: true });
  }
  if (focus?.dataset.more) {
    [...page.querySelectorAll("[data-more]")].find(b => b.dataset.more === focus.dataset.more)?.focus({ preventScroll: true });
  }
  if (focus?.dataset.job) {
    [...page.querySelectorAll("button")].find(b => b.dataset.job === focus.dataset.job)?.focus({ preventScroll: true });
  }
  updateFreshness();
}

function refresh() {
  if (!refreshTask) refreshTask = loadOverview().finally(() => { refreshTask = null; });
  return refreshTask;
}

async function loadOverview() {
  $("refresh").disabled = true;
  try {
    const response = await fetch("/api/overview", { signal: AbortSignal.timeout(45000) });
    if (!response.ok) throw new Error("Cannot read the dashboard");
    data = await response.json();
    const previous = $("host").value;
    $("host").replaceChildren(new Option("All hosts", ""), ...data.hosts.map(host => new Option(host.name, host.name)));
    if (data.hosts.some(host => host.name === previous)) $("host").value = previous;
    refreshedAt = Date.now();
    failed = false;
  } catch {
    failed = true;
  } finally {
    $("refresh").disabled = false;
    render();
  }
}

async function act(action, job) {
  if (actionPending) return;
  if (stale(job.host)) {
    updateFreshness();
    return refresh();
  }
  if (action === "resolve" && !window.confirm(`Requeue ${job.unit} on ${job.host} after checking the journal and workload output? This may repeat previous work.`)) return;
  if (stale(job.host)) return refresh();
  actionPending = true;
  const notice = $("message");
  notice.textContent = "Updating…";
  detail(job);
  try {
    const response = await fetch("/api/action", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-JobMarshal-Token": data.token },
      body: JSON.stringify({ action, host: job.host, unit: job.unit,
        resolution_id: action === "resolve" ? job.queue.resolution_id : undefined,
        reason: action === "resolve" ? "receipt_checked" : "operator" }),
      signal: AbortSignal.timeout(35000),
    });
    const output = await response.json();
    if (!response.ok) throw new Error(output.error);
    if (selected === job.key) {
      notice.textContent = ({ pause: "Future starts paused.", resume: "Automatic admission resumed." })[action]
        || `Request received · ${readable(output.state)}`;
    }
  } catch {
    if (selected === job.key) notice.textContent = "Update unconfirmed. Check job history before retrying.";
  } finally {
    if (refreshTask) await refreshTask;
    await refresh();
    actionPending = false;
    render();
  }
}

for (const name of ["query", "host", "filter"]) {
  $(name).addEventListener(name === "query" ? "input" : "change", () => { limits.clear(); render(); });
}
$("refresh").addEventListener("click", refresh);
$("inspector").addEventListener("close", () => {
  // A queued close event belongs to the previous selection after a rapid reopen.
  if ($("inspector").open) return;
  const previous = [...$("content").querySelectorAll("button")].find(b => b.dataset.job === selected);
  previous?.focus({ preventScroll: true });
  selected = null;
});
window.addEventListener("hashchange", () => {
  $("inspector").close();
  render();
  window.scrollTo(0, 0);
});
render();
refresh();
setInterval(refresh, 20000);
setInterval(updateFreshness, 5000);
