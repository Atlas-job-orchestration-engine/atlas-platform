const el = (id) => document.getElementById(id);
const pretty = (value) => JSON.stringify(value, null, 2);
let jobs = [],
  templates = [],
  selected,
  preview,
  run,
  timer,
  version = 0;
async function api(path, body) {
  const options =
    body === undefined
      ? {}
      : {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-Atlas": "1" },
          body: JSON.stringify(body),
        };
  const response = await fetch("/api/" + path, options);
  if (!response.headers.get("Content-Type")?.includes("application/json"))
    throw Error("Request failed (" + response.status + ")");
  const data = await response.json();
  if (!response.ok) throw Error(data.error || "Request failed");
  return data;
}
function message(error) {
  el("notice").textContent = error.message;
}
function button(parent, title, caption, action, active) {
  const b = document.createElement("button");
  b.textContent = title;
  const span = document.createElement("span");
  span.textContent = caption;
  b.append(span);
  b.classList.toggle("selected", active);
  b.onclick = () => action().catch(message);
  el(parent).append(b);
}
function renderJobs() {
  el("jobs").replaceChildren();
  for (const item of jobs) {
    const j = item.job;
    button(
      "jobs",
      j.nodeId,
      j.jobType + " · v" + j.jobDefinitionVersion,
      () => select(item),
      selected?.id === item.id && !run,
    );
  }
}
async function historyList() {
  const items = await api("history");
  el("history").replaceChildren();
  for (const item of items)
    button(
      "history",
      item.node,
      new Date(item.time).toLocaleString(),
      () => follow(item.id),
      run === item.id,
    );
}
function show(command) {
  el("preview").classList.toggle("active", command);
  el("details").classList.toggle("active", !command);
  el("json").textContent =
    pretty(command ? preview?.command : selected?.job) || "Select a job.";
  el("topic").textContent = command
    ? preview?.topic || ""
    : selected?.job.aws.resourceArn || "";
}
function reset() {
  clearTimeout(timer);
  version++;
  el("produce").disabled = true;
  el("notice").textContent = "";
  el("terminal").textContent = "Waiting for a command…";
  el("status").textContent = "Idle";
}
async function select(item) {
  reset();
  const current = version;
  selected = item;
  run = null;
  renderJobs();
  el("name").textContent = item.job.nodeId;
  el("type").textContent = item.job.jobType;
  const draft = await api("preview/" + item.id, {});
  if (current !== version) return;
  preview = draft;
  show(true);
  el("produce").disabled = false;
  await historyList();
}
function line(event) {
  const data = event.observation || event.command;
  const row = document.createElement(data ? "details" : "div");
  const title = data ? document.createElement("summary") : row;
  const time = document.createElement("time");
  time.textContent = event.time.slice(11, 23) + " UTC  ";
  const label = document.createElement("b");
  label.textContent = event.service + "  ";
  title.append(time, label, event.message);
  if (event.observation) {
    const obs = event.observation;
    title.append(
      " · " +
        obs.evidence.source +
        " · " +
        (obs.nativeStatus || obs.evidence.reference),
    );
    el("status").textContent = obs.executionStatus;
  } else if (event.topic) title.append(" · " + event.topic);
  if (data) {
    const pre = document.createElement("pre");
    pre.textContent = pretty(data);
    row.append(title, pre);
  }
  el("terminal").append(row);
}
async function follow(id) {
  reset();
  run = id;
  const current = version;
  let count = -1;
  el("status").textContent = "Listening";
  async function poll() {
    try {
      const result = await api("runs/" + id);
      if (current !== version) return;
      if (count !== result.events.length) {
        const c = result.command;
        selected = jobs.find((item) =>
          [
            "nodeId",
            "tenantId",
            "applicationId",
            "targetRef",
            "targetVersion",
            "jobType",
            "jobDefinitionVersion",
          ].every((k) => item.job[k] === c[k]),
        );
        preview = { command: c, topic: "atlas.execution.command.aws.v1" };
        el("type").textContent = c.jobType + " / " + c.jobRunId;
        el("name").textContent = c.nodeId;
        if (count === -1) show(true);
        const open = Array.from(el("terminal").children, (child) => child.open);
        el("terminal").replaceChildren();
        result.events.forEach(line);
        Array.from(el("terminal").children).forEach(
          (child, i) => (child.open = !!open[i]),
        );
        if (!open.some(Boolean))
          el("terminal").scrollTop = el("terminal").scrollHeight;
        count = result.events.length;
        renderJobs();
      }
      if (
        ["SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED"].includes(
          el("status").textContent,
        )
      )
        return;
    } catch (error) {
      if (current === version) message(error);
    }
    if (current === version) timer = setTimeout(poll, 1500);
  }
  await Promise.all([historyList(), poll()]);
}
async function refresh(id) {
  [jobs, templates] = await Promise.all([api("jobs"), api("templates")]);
  renderJobs();
  if (jobs.length) await select(jobs.find((item) => item.id === id) || jobs[0]);
  else await historyList();
}
el("add").onclick = () => {
  el("source").value = pretty(templates[0]);
  el("problem").textContent = "";
  el("editor").showModal();
};
el("close").onclick = () => el("editor").close();
for (const [id, type] of Object.entries({
  batch: "AWS_BATCH_JOB",
  ssm: "EC2_SSM_COMMAND",
  "lambda-sync": "LAMBDA_SYNC",
  "lambda-async": "LAMBDA_ASYNC",
  glue: "GLUE_ETL_JOB",
  ecs: "ECS_RUN_TASK",
})) {
  el(id).onclick = () => {
    el("source").value = pretty(templates.find((job) => job.jobType === type));
    el("problem").textContent = "";
  };
}
el("file").onchange = async (e) => {
  const file = e.target.files[0];
  if (file) el("source").value = await file.text();
  e.target.value = "";
};
el("register").onsubmit = async (e) => {
  e.preventDefault();
  try {
    const saved = await api("jobs", JSON.parse(el("source").value));
    el("editor").close();
    await refresh(saved.ids[0]);
  } catch (error) {
    el("problem").textContent = error.message;
  }
};
el("produce").onclick = async () => {
  el("produce").disabled = true;
  const id = preview.command.jobRunId;
  const current = version;
  try {
    await api("produce/" + id, {});
    if (current === version) await follow(id);
  } catch (error) {
    message(error);
    await historyList();
  }
};
el("preview").onclick = () => show(true);
el("details").onclick = () => show(false);
el("refresh").onclick = () => refresh().catch(message);
el("copy").onclick = () =>
  navigator.clipboard.writeText(el("json").textContent).catch(message);
refresh().catch(message);
