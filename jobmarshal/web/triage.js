"use strict";

// Keep the inventory intact. These labels only determine where a row appears.
globalThis.JobTriage = (() => {
  const day = 86400;

  // systemctl reports wall times in the host's zone. Never interpret a missing
  // or ambiguous zone in the browser's locale, or normalise an invalid date.
  function utcSeconds(value) {
    const match = /^(?:[A-Za-z]{3} )?(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d) (?:UTC|GMT)$/.exec(value);
    if (!match) return NaN;
    const iso = match[1] + "T" + match[2] + ".000Z";
    const ms = Date.parse(iso);
    return Number.isFinite(ms) && new Date(ms).toISOString() === iso ? ms / 1000 : NaN;
  }

  function lastFailure(host, unit) {
    // Incidents can be split by result. Do not mistake a later activation
    // for recovery, or let a first, more frequent failure mask a newer one.
    let latest = host.activity?.[unit]?.last_failure_at ?? 0;
    for (const incident of host.incidents ?? []) {
      if (incident.unit === unit) latest = Math.max(latest, incident.last_at);
    }
    return latest;
  }

  function status(stateName, category = stateName, reason = "") {
    return { stateName, category, reason };
  }

  function currentQueue(row) {
    const queue = row.queue ?? {};
    // Releasing a policy retains its receipts. Only unfinished dispatches still matter.
    if (row.managed === false && !["queued", "retry_wait", "starting", "running", "uncertain"].includes(queue.state)) {
      return { events: queue.events, last_run: queue.last_run };
    }
    return queue;
  }

  function serviceExit(service) {
    const code = service.ExecMainStatus;
    if (code == null || code === "") return "";
    if (["2", "3"].includes(service.ExecMainCode) || ["signal", "core-dump"].includes(service.Result)) return "signal " + code;
    return service.ExecMainCode === "1" || service.Result === "exit-code" ? "exit code " + code : "";
  }

  function classify(row, host) {
    const job = currentQueue(row);
    const service = row.systemd ?? {};
    const now = host.checked_at;
    if (job.state === "uncertain") return status("uncertain", "attention", "Check the original output before starting another run.");
    if (row.state === "running") return status(job.state === "starting" ? "starting" : "running", "running");
    if (job.state === "failed") return status("failed", "attention", "Check the latest attempt and its output.");
    if (job.state === "deferred") return status("deferred", "attention", "Check what prevented the job from finishing.");
    if (job.paused) return status("paused", "waiting");
    if (["queued", "retry_wait"].includes(job.state)) return status(job.state, "waiting");

    const failure = lastFailure(host, row.unit);
    if (row.state === "failed") {
      if (row.managed === false && Array.isArray(row.timers) && !row.timers.length) {
        if (service.Transient === "no") {
          return status("infrastructure", "infrastructure", "Unmanaged host service with no timer. Check its systemd status.");
        }
        const exit = utcSeconds(service.ExecMainExitTimestamp);
        if (service.Transient === "yes" && (!service.Restart || service.Restart === "no") &&
            Number.isFinite(now) && Math.max(exit, failure) < now - day) {
          return status("historical", "historical", "Temporary service with no timer. It failed over 24 hours ago.");
        }
      }
      const exit = serviceExit(service);
      return status("failed", "attention", exit ? "Systemd reported " + exit + ". Check the service log." :
        "Check the service result and the latest run.");
    }

    if (Number.isFinite(now) && failure > 0 && failure >= now - day && failure < now) {
      const run = job.last_run;
      if (row.managed && job.state === "succeeded" && run?.verification === "verified" &&
          failure < run.started_at && run.started_at <= run.finished_at && run.finished_at <= now) {
        return status("recovered", "recovered", "A later run produced verified output.");
      }
      if (row.managed === false && service.ActiveState === "inactive" && service.Result === "success") {
        const start = utcSeconds(service.ExecMainStartTimestamp);
        const exit = utcSeconds(service.ExecMainExitTimestamp);
        if (failure < start && start <= exit && exit <= now) {
          return status("recovered", "recovered", "A later run exited successfully. Output was not verified.");
        }
      }
    }
    return status(job.state === "succeeded" ? "succeeded" : row.state, row.state);
  }

  return { classify, utcSeconds, currentQueue, serviceExit };
})();
