(() => {
  const params = new URLSearchParams(location.search);
  const view = params.get("view");
  const jobId = params.get("run");
  const admin = view === "admin";
  const reports = admin || view === "reports";
  const $ = (id) => document.getElementById(id);
  const statusLabels = { open: "Open", in_progress: "In progress", resolved: "Resolved" };
  let token = null;
  let offset = 0;
  let reportPageRequest = 0;
  const diagnosticHistory = [];

  function runLink(id) {
    return `/web/run-support.html?run=${encodeURIComponent(id)}`;
  }

  function presentError(error) {
    try {
      const { detail } = JSON.parse(error.message);
      if (typeof detail === "string") return detail;
      if (typeof detail?.message === "string") {
        return [detail.message, ...(detail.issues || []).map((issue) => issue.message)].join("\n");
      }
      if (Array.isArray(detail)) return detail.map((issue) => issue.msg).join("\n");
    } catch {
      // Client errors may already be plain text.
    }
    return error.message;
  }

  function showError(error) {
    const node = $("run-support-feedback");
    node.textContent = presentError(error);
    node.classList.remove("hidden");
  }

  function evidenceMarkup(evidence) {
    const fields = [
      ["Status", evidence.status], ["Engine", evidence.engine], ["Device", evidence.device],
      ["Step", evidence.step], ["Progress recorded", formatTimestamp(evidence.progress_at)],
      ["Worker heartbeat", formatTimestamp(evidence.heartbeat_at)], ["Error", evidence.error],
      ["Frames", Array.isArray(evidence.frames) && evidence.frames.join(", ")],
      ["Channels", Array.isArray(evidence.channels) && evidence.channels.join(", ")],
      ["Code commit", evidence.code_commit], ["Compute release", evidence.compute_release],
      ["Pipeline snapshot", evidence.pipeline_snapshot], ["Target", evidence.execution_target_id],
    ];
    const rows = fields.filter(([, value]) => value).map(([label, value]) => `
      <div class="run-detail-row">
        <span class="run-detail-label">${label}</span>
        <span class="run-detail-value">${escapeHtml(value)}</span>
      </div>`).join("");
    const logs = (evidence.logs || []).join("\n");
    return `${rows}${logs ? `<details><summary>Recent output</summary><pre class="run-progress-lines">${escapeHtml(logs)}</pre></details>` : ""}`;
  }

  function parseIndices(value) {
    if (!value.trim()) return undefined;
    const indexes = value.split(",").map((part) => part.trim());
    if (indexes.some((part) => !/^[1-9]\d*$/.test(part) || !Number.isSafeInteger(Number(part)))) {
      throw new Error("Enter positive integers separated by commas.");
    }
    return indexes.map(Number);
  }

  async function loadRun(session) {
    const { evidence, rerun_unavailable } = await apiGet(`/run-support/runs/${encodeURIComponent(jobId)}`);
    if (token !== session) return;
    $("support-run-heading").textContent = evidence.run_id || "Run evidence";
    $("support-run-evidence").innerHTML = evidenceMarkup(evidence);
    const project = $("support-project-link");
    project.classList.toggle("hidden", !evidence.project_id);
    if (evidence.project_id) project.href = `/web/project.html?id=${encodeURIComponent(evidence.project_id)}`;
    $("support-rerun-panel").classList.toggle("hidden", Boolean(rerun_unavailable));
    const reason = $("support-rerun-unavailable");
    reason.textContent = rerun_unavailable;
    reason.classList.toggle("hidden", !rerun_unavailable);
    $("support-rerun-form").elements.channels.closest("label").classList.toggle("hidden", evidence.engine === "python");
    $("support-run").classList.remove("hidden");
  }

  async function loadRuns(session) {
    const runs = await apiGet("/run-support/runs");
    if (token !== session) return;
    const select = $("support-run-select");
    select.replaceChildren(new Option("Choose a run", ""), ...runs.map((run) =>
      new Option(`${run.project} · ${run.status} · ${formatTimestamp(run.created_at)}`, run.id)
    ));
    select.disabled = !runs.length;
    $("support-run-empty").classList.toggle("hidden", Boolean(runs.length));
    $("support-run-picker").classList.remove("hidden");
  }

  async function loadReports(session = token) {
    const request = ++reportPageRequest;
    const query = new URLSearchParams({ admin: String(admin), offset: String(offset) });
    const filter = $("support-reports-filter").value;
    if (filter) query.set("status", filter);
    const rows = await apiGet(`/run-support/reports?${query}`);
    if (token !== session || request !== reportPageRequest) return;
    const list = $("support-report-list");
    list.innerHTML = rows.length ? rows.map((report) => `
      <article class="support-report">
        <div class="panel-header">
          <strong>${escapeHtml(statusLabels[report.status])}</strong>
          <small class="muted">${escapeHtml(formatTimestamp(report.created_at))}${admin ? ` · ${escapeHtml(report.reporter_key)}` : ""}</small>
        </div>
        <p class="support-answer">${escapeHtml(report.description)}</p>
        ${report.job_id ? `<a href="${runLink(report.job_id)}">Open run</a>` : ""}
        <details><summary>Reported evidence</summary>${evidenceMarkup(report.evidence)}</details>
        ${admin ? `<form class="toolbar" data-report-id="${escapeHtml(report.id)}">
          <label class="field compact"><span>Review status</span><select name="status">
            ${Object.entries(statusLabels).map(([key, label]) => `<option value="${key}" ${key === report.status ? "selected" : ""}>${label}</option>`).join("")}
          </select></label>
          <button type="submit">Update status</button>
        </form>` : ""}
      </article>`).join("") : '<p class="muted">No reports found.</p>';
    $("support-reports-prev").disabled = offset === 0;
    $("support-reports-next").disabled = rows.length < 30;
    $("support-reports").classList.remove("hidden");
  }

  function onSubmit(id, feedbackId, action) {
    $(id).addEventListener("submit", async (event) => {
      event.preventDefault();
      const form = event.target;
      const button = form.querySelector('button[type="submit"]');
      if (button.disabled) return;
      const session = token;
      const feedback = $(feedbackId);
      button.disabled = true;
      feedback.textContent = "Working…";
      try {
        const showResult = await action(new FormData(form));
        if (token === session) showResult(feedback);
      } catch (error) {
        if (token === session) feedback.textContent = presentError(error);
      } finally {
        button.disabled = false;
      }
    });
  }

  onSubmit("support-diagnostic-form", "support-diagnostic-answer", async (fields) => {
    const question = fields.get("question").trim();
    const data = await apiPost(`/run-support/runs/${encodeURIComponent(jobId)}/diagnose`, {
      question, history: diagnosticHistory.slice(-3),
    });
    return (feedback) => {
      const answer = String(data.answer).replace(/<think\b[^>]*>[\s\S]*?(?:<\/think\s*>|$)/gi, "").trim();
      const item = document.createElement("article");
      item.className = "support-answer";
      const prompt = document.createElement("strong");
      prompt.textContent = question;
      const response = document.createElement("p");
      response.textContent = answer;
      item.append(prompt, response);
      $("support-diagnostic-history").append(item);
      if (data.model !== "hub-evidence") {
        diagnosticHistory.push({ question: question.slice(0, 400), answer: answer.slice(0, 800) });
      }
      $("support-diagnostic-form").elements.question.value = "";
      feedback.textContent = "";
    };
  });
  onSubmit("support-rerun-form", "support-rerun-result", async (fields) => {
    const job = await apiPost(`/run-support/runs/${encodeURIComponent(jobId)}/rerun`, {
      device: fields.get("device") || undefined,
      frames: parseIndices(fields.get("frames")),
      channels: parseIndices(fields.get("channels")),
    });
    return (feedback) => {
      const link = document.createElement("a");
      link.href = runLink(job.id);
      link.textContent = "Open new run";
      feedback.replaceChildren("New run queued. ", link);
    };
  });
  onSubmit("support-report-form", "support-report-result", async (fields) => {
    const report = await apiPost(`/run-support/runs/${encodeURIComponent(jobId)}/reports`, { description: fields.get("description") });
    return (feedback) => {
      const link = document.createElement("a");
      link.href = "/web/run-support.html?view=reports";
      link.textContent = "View my reports";
      feedback.replaceChildren(`Report recorded · ${statusLabels[report.status]}. `, link);
    };
  });

  $("support-report-list").addEventListener("submit", async (event) => {
    event.preventDefault();
    const form = event.target;
    const button = form.querySelector('button[type="submit"]');
    if (button.disabled) return;
    button.disabled = true;
    try {
      await apiPatch(`/run-support/reports/${encodeURIComponent(form.dataset.reportId)}`, { status: form.elements.status.value });
      await loadReports();
    } catch (error) {
      showError(error);
    } finally {
      button.disabled = false;
    }
  });

  $("support-run-select").addEventListener("change", (event) => {
    if (event.target.value) location.href = runLink(event.target.value);
  });
  $("support-reports-filter").addEventListener("change", () => { offset = 0; loadReports().catch(showError); });
  $("support-reports-prev").addEventListener("click", () => { offset -= 30; loadReports().catch(showError); });
  $("support-reports-next").addEventListener("click", () => { offset += 30; loadReports().catch(showError); });

  function updateSession() {
    const session = state.currentUser ? state.sessionToken : "";
    if (session === token) return;
    token = session;
    for (const id of ["support-run", "support-run-picker", "support-reports", "run-support-feedback"]) {
      $(id).classList.add("hidden");
    }
    for (const form of document.querySelectorAll("#support-run form")) form.reset();
    for (const result of document.querySelectorAll(".support-answer")) result.textContent = "";
    $("support-run-evidence").replaceChildren();
    $("support-report-list").replaceChildren();
    $("support-diagnostic-history").replaceChildren();
    diagnosticHistory.length = 0;
    if (!session) return;
    if (reports) {
      const title = admin ? "Bug Reports" : "My reports";
      $("run-support-title").textContent = title;
    }
    const task = reports ? loadReports(session) : jobId ? loadRun(session) : loadRuns(session);
    task.catch((error) => { if (token === session) showError(error); });
  }

  window.addEventListener("detecdiv-session", updateSession);
  updateSession();
})();
