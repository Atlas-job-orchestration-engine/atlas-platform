const el = id => document.getElementById(id);
const pretty = value => JSON.stringify(value, null, 2);
const { catalog, info, sample } = window.atlasConnectors;
const state = {
  jobs: [], templates: [], history: [], selected: null, preview: null, run: null,
  timer: null, generation: 0, page: "workspace", sampleKind: "handoff", guideLoaded: false
};
const terminalStates = new Set(["SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED", "UNKNOWN"]);
let toastTimer;

function element(tag, className, content) {
  const item = document.createElement(tag);
  if (className) item.className = className;
  if (content !== undefined) item.textContent = content;
  return item;
}
function button(label, className, action) {
  const item = element("button", className, label);
  item.type = "button";
  item.onclick = () => Promise.resolve(action()).catch(error => message(error, "global-notice"));
  return item;
}
function text(id, value) {
  el(id).textContent = value ?? "—";
}
function message(error, id = "notice") {
  const item = el(id);
  item.textContent = error?.message || String(error || "");
  item.hidden = !item.textContent;
}
function clearMessage(id) {
  el(id).hidden = true;
  el(id).textContent = "";
}
function toast(value) {
  text("toast", value);
  el("toast").hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el("toast").hidden = true; }, 2300);
}
async function copyText(value) {
  await navigator.clipboard.writeText(value);
  toast("Copied to clipboard");
}
function downloadJson(name, value) {
  const url = URL.createObjectURL(new Blob([pretty(value) + "\n"], { type: "application/json" }));
  const anchor = element("a");
  anchor.href = url;
  anchor.download = name + ".json";
  anchor.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
async function api(path, body) {
  const options = body === undefined ? {} : {
    method: "POST", headers: { "Content-Type": "application/json", "X-Atlas": "1" },
    body: JSON.stringify(body)
  };
  const response = await fetch("/api/" + path, options);
  if (!response.headers.get("Content-Type")?.includes("application/json")) {
    throw Error("Request failed (" + response.status + ").");
  }
  const data = await response.json();
  if (!response.ok) {
    const error = Error(data.error || "Request failed");
    error.status = response.status;
    error.data = data;
    throw error;
  }
  return data;
}
function setConnection(connected) {
  const item = el("connection");
  item.dataset.state = connected ? "connected" : "error";
  item.replaceChildren(element("span", "status-dot"), connected ? "Console connected" : "Connection unavailable");
}
function isExternal(job) {
  return job?.aws?.credentialRef === "sts-assume-role";
}
function scopeLabel(job) {
  return isExternal(job) ? "Cross-account" : "Mumbai pilot";
}
function populateOptions(select, values, placeholder, previous = select.value) {
  select.replaceChildren();
  if (placeholder) select.append(new Option(placeholder, ""));
  for (const [value, label] of values) select.append(new Option(label, value));
  if ([...select.options].some(option => option.value === previous)) select.value = previous;
}
function uniqueValues(items, read, label = value => value) {
  return [...new Set(items.map(read).filter(Boolean))].sort().map(value => [value, label(value)]);
}

// Navigation
async function loadGuide() {
  if (state.guideLoaded) return;
  const response = await fetch("/assets/onboarding.md");
  if (!response.ok) throw Error("Could not load the onboarding guide (" + response.status + ").");
  window.atlasGuide.render(await response.text(), el("guide-content"), el("guide-toc"), copyText);
  state.guideLoaded = true;
}
function showPage(page, changeHash = true) {
  state.page = ["workspace", "templates", "guide"].includes(page) ? page : "workspace";
  document.querySelectorAll("[data-view]").forEach(view => {
    view.hidden = view.dataset.view !== state.page;
  });
  document.querySelectorAll(".nav-button").forEach(item => {
    const active = item.dataset.page === state.page;
    item.classList.toggle("active", active);
    if (active) item.setAttribute("aria-current", "page");
    else item.removeAttribute("aria-current");
  });
  if (changeHash && location.hash !== "#" + state.page) location.hash = state.page;
  if (state.page === "guide") {
    loadGuide().then(() => {
      const anchor = location.hash.slice(1);
      if (anchor.startsWith("guide-")) el(anchor)?.scrollIntoView();
    }).catch(error => {
      el("guide-content").replaceChildren(element("p", "alert", error.message));
    });
  }
}
function pageFromHash() {
  const hash = location.hash.slice(1);
  showPage(hash.startsWith("guide-") ? "guide" : hash, false);
}
document.querySelectorAll("[data-page]").forEach(item => {
  item.onclick = () => showPage(item.dataset.page);
});
window.addEventListener("hashchange", pageFromHash);

// Workspace and run history
function renderCounts() {
  text("job-count", state.jobs.length);
  text("target-count", state.templates.length);
  text("account-count", new Set(state.templates.map(item => item.aws.accountId)).size);
  text("connector-count", new Set(state.templates.map(item => item.jobType)).size);
}
function listItem(title, caption, handler, active) {
  const item = button("", "list-item", handler);
  item.classList.toggle("selected", Boolean(active));
  item.setAttribute("aria-pressed", String(Boolean(active)));
  item.append(element("strong", "", title), element("span", "item-caption", caption));
  return item;
}
function renderJobs() {
  const search = el("job-search").value.trim().toLowerCase();
  const account = el("account-filter").value;
  el("jobs").replaceChildren();
  for (const item of state.jobs) {
    const j = item.job;
    const haystack = [j.nodeId, j.applicationId, j.tenantId, j.jobType, j.targetRef, j.aws.accountId, j.aws.region].join(" ").toLowerCase();
    if ((account && j.aws.accountId !== account) || (search && !haystack.includes(search))) continue;
    el("jobs").append(listItem(
      j.nodeId, info(j.jobType).label + " · " + j.aws.region + " · v" + j.jobDefinitionVersion,
      () => selectJob(item), state.selected?.id === item.id
    ));
  }
  if (!el("jobs").children.length) el("jobs").append(element("p", "empty-list", "No matching registered jobs."));
}
function renderHistory() {
  el("history").replaceChildren();
  text("history-count", state.history.length);
  for (const item of state.history) {
    const time = new Date(item.time);
    el("history").append(listItem(item.node,
      time.toLocaleString(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" }),
      () => followRun(item.id), state.run === item.id));
  }
  if (!state.history.length) el("history").append(element("p", "empty-list", "No executions yet."));
}
async function loadHistory() {
  state.history = await api("history");
  renderHistory();
}
function showConfig(command) {
  el("preview").classList.toggle("active", command);
  el("details").classList.toggle("active", !command);
  el("preview").setAttribute("aria-selected", String(command));
  el("details").setAttribute("aria-selected", String(!command));
  text("code-label", command ? "Kafka command JSON" : "Job JSON");
  text("topic", command ? state.preview?.topic || "Kafka request is being prepared." :
    state.selected?.job.aws.resourceArn || "Registered AWS binding");
  text("json", pretty(command ? state.preview?.command : state.selected?.job) || "Select a job.");
}
function renderSelected(job) {
  el("empty-workspace").hidden = Boolean(job);
  el("selected-workspace").hidden = !job;
  if (!job) return;
  text("name", job.nodeId);
  text("type", info(job.jobType).label);
  text("scope-tag", scopeLabel(job));
  el("scope-tag").classList.toggle("external", isExternal(job));
  text("job-description", job.tenantId + " / " + job.applicationId + " · " + info(job.jobType).description);
  text("job-account", job.aws.accountId);
  text("job-region", job.aws.region);
  text("job-target", job.targetRef + " · v" + job.targetVersion);
  text("job-app", job.applicationId);
  text("job-version", "Definition v" + job.jobDefinitionVersion);
}
function setStatus(status) {
  el("status").dataset.status = status;
  text("status", status.charAt(0) + status.slice(1).toLowerCase().replaceAll("_", " "));
}
function resetRun() {
  clearTimeout(state.timer);
  state.generation++;
  state.preview = null;
  el("produce").disabled = true;
  el("produce").hidden = false;
  el("run-new").hidden = true;
  clearMessage("notice");
  el("run-summary").hidden = true;
  el("diagnostic").hidden = true;
  el("terminal").replaceChildren();
  const empty = element("div", "timeline-empty");
  empty.append(element("span", "", "◎"), element("h3", "", "Ready to execute"),
    element("p", "", "Run the job to see the command, routing, submission and outcome here."));
  el("terminal").append(empty);
  text("event-count", "");
  setStatus("READY");
}
async function selectJob(item) {
  resetRun();
  const generation = state.generation;
  state.selected = item;
  state.run = null;
  renderSelected(item.job);
  renderJobs();
  renderHistory();
  showConfig(false);
  try {
    const draft = await api("preview/" + item.id, {});
    if (generation !== state.generation) return;
    state.preview = draft;
    el("produce").disabled = false;
    if (el("preview").classList.contains("active")) showConfig(true);
  } catch (error) {
    if (generation === state.generation) message(error);
  }
}
function matchJob(command) {
  return state.jobs.find(item => [
    "nodeId", "tenantId", "applicationId", "targetRef", "targetVersion", "jobType", "jobDefinitionVersion"
  ].every(field => item.job[field] === command[field]));
}
function diagnose(observation) {
  el("diagnostic").hidden = !observation || !["FAILED", "TIMED_OUT", "UNKNOWN"].includes(observation.executionStatus);
  if (el("diagnostic").hidden) return;
  const reason = String(observation.evidence?.reference || observation.nativeStatus || "AWS execution failure");
  const denied = /accessdenied|unauthoriz|role_mismatch|forbidden/i.test(reason);
  text("diagnostic-title", denied ? "AWS authorization failed" : observation.executionStatus === "UNKNOWN" ? "Submission status is uncertain" : "Execution failed");
  const native = observation.nativeExecutionId ? "" : " AWS did not return a native execution ID.";
  text("diagnostic-text", denied ?
    "Check the target role trust, required IAM permissions and account policies. AWS response: " + reason + "." + native :
    reason + "." + native);
}
function eventRow(event) {
  const data = event.observation || event.command;
  const observation = event.observation;
  const row = element("div", "event-row");
  if (observation) {
    row.dataset.state = observation.executionStatus === "SUCCEEDED" ? "success" :
      ["FAILED", "TIMED_OUT"].includes(observation.executionStatus) ? "failure" : "progress";
  }
  const block = data ? element("details") : element("div");
  const title = data ? element("summary") : element("div");
  const top = element("div", "event-top");
  top.append(element("span", "event-source", event.service));
  if (observation) top.append(element("span", "event-state", observation.executionStatus));
  top.append(element("time", "event-time", (event.time || "").slice(11, 23) + " UTC"));
  title.append(top, element("span", "event-message", event.message));
  const caption = observation ? [observation.evidence?.source, observation.nativeStatus || observation.evidence?.reference].filter(Boolean).join(" · ") : event.topic;
  if (caption) title.append(element("span", "event-description", caption));
  block.append(title);
  if (data) block.append(element("pre", "event-json", pretty(data)));
  row.append(block);
  return row;
}
async function followRun(id) {
  resetRun();
  state.run = id;
  const generation = state.generation;
  let count = -1;
  setStatus("LISTENING");
  el("run-summary").hidden = false;
  text("run-id", id);
  text("native-id", "Waiting for AWS");
  el("produce").hidden = true;
  el("run-new").hidden = false;
  renderHistory();
  if (matchMedia("(max-width: 760px)").matches) {
    document.querySelector(".execution-card").scrollIntoView({ block: "start" });
  }

  async function poll() {
    try {
      const result = await api("runs/" + id);
      if (generation !== state.generation) return;
      if (count !== result.events.length) {
        const command = result.command;
        const matching = matchJob(command);
        state.selected = matching || null;
        state.preview = { command, topic: "atlas.execution.command.aws.v1" };
        if (matching) renderSelected(matching.job);
        else {
          el("empty-workspace").hidden = true;
          el("selected-workspace").hidden = false;
          text("name", command.nodeId);
          text("type", info(command.jobType).label);
          text("job-target", command.targetRef + " · v" + command.targetVersion);
          text("job-app", command.applicationId);
          text("job-account", "—"); text("job-region", "—");
          text("job-version", "Definition v" + command.jobDefinitionVersion);
          text("scope-tag", "Historical run");
          text("job-description", "Tenant " + command.tenantId);
        }
        if (count === -1) showConfig(true);
        const expanded = [...el("terminal").querySelectorAll("details")].map(item => item.open);
        el("terminal").replaceChildren(...result.events.map(eventRow));
        [...el("terminal").querySelectorAll("details")].forEach((item, i) => { item.open = Boolean(expanded[i]); });
        if (!expanded.some(Boolean)) el("terminal").scrollTop = el("terminal").scrollHeight;
        count = result.events.length;
        text("event-count", count + (count === 1 ? " event" : " events"));
        const observations = result.events.map(event => event.observation).filter(Boolean);
        const last = observations.at(-1);
        const native = observations.findLast(item => item.nativeExecutionId);
        text("native-id", native?.nativeExecutionId || (last && terminalStates.has(last.executionStatus) ? "No native ID" : "Waiting for AWS"));
        if (last) { setStatus(last.executionStatus); diagnose(last); }
        if (state.run === id) renderJobs();
      }
      if (terminalStates.has(el("status").dataset.status)) return;
    } catch (error) {
      if (generation === state.generation) message(error);
    }
    if (generation === state.generation) state.timer = setTimeout(poll, 1800);
  }
  await Promise.all([loadHistory().catch(error => message(error)), poll()]);
}

async function refresh(id) {
  clearMessage("global-notice");
  [state.jobs, state.templates] = await Promise.all([api("jobs"), api("templates")]);
  setConnection(true);
  renderCounts();
  populateOptions(el("account-filter"), uniqueValues(state.jobs, item => item.job.aws.accountId), "All accounts");
  populateOptions(el("template-type"), uniqueValues(state.templates, item => item.jobType, kind => info(kind).label), "All connectors");
  populateOptions(el("template-account"), uniqueValues(state.templates, item => item.aws.accountId), "All accounts");
  renderTemplates();
  renderJobs();
  await loadHistory();
  if (state.jobs.length) {
    await selectJob(state.jobs.find(item => item.id === (id || state.selected?.id)) || state.jobs[0]);
  } else {
    state.selected = null;
    resetRun();
    renderSelected(null);
  }
}
async function runJob() {
  if (!state.selected || !state.preview || state.run) return;
  const id = state.preview.command.jobRunId;
  const generation = state.generation;
  el("produce").disabled = true;
  clearMessage("notice");
  setStatus("SUBMITTING");
  try {
    await api("produce/" + id, {});
    if (generation === state.generation) await followRun(id);
  } catch (error) {
    if (generation !== state.generation) return;
    if (error.data?.run) {
      await followRun(error.data.run);
      message(error);
    } else if (error.status === 409 && /expired/i.test(error.message)) {
      await selectJob(state.selected);
      message("The preview expired. A fresh request is ready. Click Run job to submit.");
    } else {
      message(error);
      el("produce").disabled = false;
      setStatus("READY");
    }
  }
}

// Approved templates and new-account samples
function facts(items) {
  const list = element("dl", "template-facts");
  for (const [title, value] of items) {
    const row = element("div");
    row.append(element("dt", "", title), element("dd", "", value));
    list.append(row);
  }
  return list;
}
function renderTemplates() {
  const type = el("template-type").value;
  const account = el("template-account").value;
  const visible = state.templates.filter(job => (!type || job.jobType === type) && (!account || job.aws.accountId === account));
  text("template-count", visible.length + (visible.length === 1 ? " target" : " targets"));
  const cards = el("template-cards");
  cards.replaceChildren();
  for (const job of visible) {
    const meta = info(job.jobType);
    const card = element("article", "template-card");
    const top = element("div", "job-overline");
    top.append(element("span", "connector-tag", meta.label),
      element("span", "scope-tag" + (isExternal(job) ? " external" : ""), scopeLabel(job)));
    const actions = element("div", "template-actions");
    actions.append(
      button("Use template", "primary compact", () => openEditor(state.templates.indexOf(job))),
      button("Copy", "secondary compact", () => copyText(pretty(job))),
      button("Download", "secondary compact", () => downloadJson(job.targetRef + "-v" + job.targetVersion, job))
    );
    card.append(top, element("h3", "", job.targetRef), element("p", "", meta.description),
      facts([["Account", job.aws.accountId], ["Region", job.aws.region], ["Version", "v" + job.targetVersion], ["App", job.applicationId]]), actions);
    cards.append(card);
  }
  if (!visible.length) cards.append(element("p", "empty-list", "No approved templates match these filters."));
}
function selectedSample() {
  return sample(el("handoff-type").value);
}
function sampleValue() {
  const data = selectedSample();
  if (!data) return null;
  return data[state.sampleKind];
}
function renderSampleCode() {
  const example = selectedSample();
  const value = sampleValue();
  for (const item of document.querySelectorAll("[data-sample]")) {
    const active = item.dataset.sample === state.sampleKind;
    item.classList.toggle("active", active);
    item.setAttribute("aria-selected", String(active));
  }
  const labels = { handoff: "Example onboarding JSON", trust: "Example role trust policy", permissions: "Example workload role policy", event: "Example EventBridge event pattern" };
  const notes = {
    handoff: "Replace the example AWS resource details and share the JSON with Atlas for target approval.",
    trust: "Add this trust statement to the workload account IAM role using the actual external ID assigned by Atlas.",
    permissions: "Attach the policy to the target IAM role after replacing the example account, region and resource ARNs.",
    event: value === null ? "Completion is provided by the synchronous response." :
      "Use a workload-region EventBridge rule with AtlasEventForwarderRole and target bus " + example.receiver + "."
  };
  text("handoff-code-label", labels[state.sampleKind]);
  text("sample-note", notes[state.sampleKind]);
  text("handoff-json", value === null ? "Synchronous Lambda returns completion in its response. An EventBridge rule is unnecessary for this job type." : pretty(value));
  el("copy-handoff").disabled = value === null;
  el("download-handoff").disabled = value === null;
}
function renderHandoff() {
  const kind = el("handoff-type").value;
  const meta = catalog[kind];
  const example = selectedSample();
  if (!meta || !example) return;
  text("handoff-description", "Trust " + example.handoff.atlasSourceRoleArn + " in your target account. Replace example values with the approved resource details.");
  const list = el("handoff-fields");
  list.replaceChildren();
  for (const [field, description] of Object.entries(meta.fields)) {
    const row = element("div");
    row.append(element("code", "", field), element("p", "", description));
    list.append(row);
  }
  renderSampleCode();
}
populateOptions(el("handoff-type"), Object.entries(catalog).map(([kind, item]) => [kind, item.label]));
el("handoff-type").onchange = renderHandoff;
document.querySelectorAll("[data-sample]").forEach(item => {
  item.onclick = () => { state.sampleKind = item.dataset.sample; renderSampleCode(); };
});
el("copy-handoff").onclick = () => {
  const value = sampleValue();
  if (value !== null) copyText(pretty(value)).catch(error => message(error, "global-notice"));
};
el("download-handoff").onclick = () => {
  const value = sampleValue();
  if (value !== null) downloadJson(el("handoff-type").value.toLowerCase() + "-" + state.sampleKind, value);
};
el("template-type").onchange = renderTemplates;
el("template-account").onchange = renderTemplates;
el("new-account").onclick = () => el("new-account-section").scrollIntoView({ block: "start" });
renderHandoff();

// Registration dialog
const editorFields = {
  "editor-tenant": "tenantId",
  "editor-application": "applicationId",
  "editor-node": "nodeId",
  "editor-version": "jobDefinitionVersion"
};
function readEditor() {
  return JSON.parse(el("source").value);
}
function syncEditorFields() {
  let job;
  try { job = readEditor(); } catch { job = null; }
  const single = job && typeof job === "object" && !Array.isArray(job);
  const external = single && (isExternal(job) || Boolean(job.targetRoleArn));
  for (const [id, field] of Object.entries(editorFields)) {
    const input = el(id);
    input.disabled = !single || (external && ["tenantId", "applicationId"].includes(field));
    input.value = single ? job[field] ?? "" : "";
  }
  text("editor-summary", single ? [
    job.jobType ? info(job.jobType).label : "Job",
    job.aws?.accountId || job.accountId,
    job.aws?.region || job.region,
    job.targetRef
  ].filter(Boolean).join(" · ") : Array.isArray(job) ? job.length + " jobs in this upload" : "Paste or upload valid JSON.");
}
function loadTemplate(index) {
  const example = state.templates[index];
  if (!example) return;
  el("target-template").value = String(index);
  el("source").value = pretty(example);
  clearMessage("problem");
  syncEditorFields();
}
function openEditor(index = 0) {
  populateOptions(el("target-template"), state.templates.map((job, i) => [
    String(i), job.aws.accountId + " / " + job.aws.region + " / " + job.targetRef +
      " · v" + job.targetVersion + " · " + job.applicationId
  ]), "Paste or upload JSON");
  clearMessage("problem");
  el("source").value = "";
  if (state.templates[index]) loadTemplate(index);
  else syncEditorFields();
  el("editor").showModal();
}
el("target-template").onchange = () => {
  const value = el("target-template").value;
  if (value !== "") loadTemplate(Number(value));
};
for (const [id, field] of Object.entries(editorFields)) {
  el(id).onchange = () => {
    try {
      const job = readEditor();
      job[field] = field === "jobDefinitionVersion" ? Number(el(id).value) : el(id).value.trim();
      el("source").value = pretty(job);
      clearMessage("problem");
      syncEditorFields();
    } catch { message("Fix the JSON before editing these fields.", "problem"); }
  };
}
el("source").oninput = syncEditorFields;
el("format-json").onclick = () => {
  try { el("source").value = pretty(readEditor()); clearMessage("problem"); syncEditorFields(); }
  catch { message("Enter valid JSON first.", "problem"); }
};
el("file").onchange = async event => {
  const file = event.target.files[0];
  if (file) {
    el("source").value = await file.text();
    el("target-template").value = "";
    clearMessage("problem");
    syncEditorFields();
  }
  event.target.value = "";
};
el("register").onsubmit = async event => {
  event.preventDefault();
  el("save-job").disabled = true;
  clearMessage("problem");
  try {
    const saved = await api("jobs", readEditor());
    await refresh(saved.ids[0]);
    el("editor").close();
    showPage("workspace");
    toast(saved.ids.length === 1 ? "Job registered" : saved.ids.length + " jobs registered");
  } catch (error) {
    message(error instanceof SyntaxError ? "Enter valid JSON." : error, "problem");
  } finally {
    el("save-job").disabled = false;
  }
};
el("add").onclick = () => openEditor();
for (const id of ["close", "cancel"]) el(id).onclick = () => el("editor").close();
el("job-search").oninput = renderJobs;
el("account-filter").onchange = renderJobs;
el("refresh").onclick = () => refresh().catch(error => { setConnection(false); message(error, "global-notice"); });
el("produce").onclick = runJob;
el("run-new").onclick = () => {
  if (state.selected) selectJob(state.selected);
  else message("Select a registered job to create a new run.");
};
el("preview").onclick = () => showConfig(true);
el("details").onclick = () => showConfig(false);
el("copy").onclick = () => copyText(el("json").textContent).catch(error => message(error));
el("copy-run").onclick = () => copyText(el("run-id").textContent).catch(error => message(error));
pageFromHash();
refresh().catch(error => { setConnection(false); message(error, "global-notice"); });
