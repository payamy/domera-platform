const form = document.querySelector("#run-form");
const source = document.querySelector("#source");
const sourceProfile = document.querySelector("#source-profile");
const target = document.querySelector("#target");
const submit = document.querySelector("#submit-run");
const deltaList = document.querySelector("#delta-list");
const preview = document.querySelector("#preview");
let sources = [];
let sourceRequest = 0;
let profileRequest = 0;
let submitting = false;
let deltaNames = [];
let selectedTable = null;
let previewRequest = 0;
let lastSuccess = null;

function message(id, text) {
  document.getElementById(id).textContent = text;
}

async function api(path, options) {
  const response = await fetch(path, options);
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    const detail = Array.isArray(body.detail)
      ? body.detail.map(error => error.msg).join(" ")
      : body.detail;
    throw new Error(detail || `Request failed (${response.status}).`);
  }
  return response.json();
}

async function loadSources() {
  const version = ++sourceRequest;
  const profile = sourceProfile.value;
  sources = [];
  source.replaceChildren(new Option("Loading tables…", ""));
  submit.disabled = true;
  message("source-message", "");
  try {
    const tables = await api(`/api/sources/postgres/tables?profile=${encodeURIComponent(profile)}`);
    if (version !== sourceRequest) return;
    sources = tables;
    source.replaceChildren(new Option(sources.length ? "Select a table" : "No readable tables found", ""));
    sources.forEach(({schema, table}, index) => source.add(new Option(`${schema}.${table}`, index)));
  } catch (error) {
    if (version !== sourceRequest) return;
    source.replaceChildren(new Option("Source unavailable", ""));
    message("source-message", error.message);
    setTimeout(() => {
      if (version === sourceRequest) void loadSources();
    }, 5000);
  }
}

async function loadProfiles() {
  const version = ++profileRequest;
  try {
    const profiles = await api("/api/sources/postgres/profiles");
    if (version !== profileRequest) return;
    const selected = sourceProfile.value;
    const needsTables = sourceProfile.disabled || !profiles.includes(selected);
    sourceProfile.replaceChildren(...profiles.map(name => new Option(name, name)));
    if (profiles.includes(selected)) sourceProfile.value = selected;
    sourceProfile.disabled = false;
    if (needsTables) void loadSources();
  } catch (error) {
    if (version !== profileRequest) return;
    message("source-message", error.message);
    setTimeout(() => {
      if (version === profileRequest) void loadProfiles();
    }, 5000);
  }
}

const profileDialog = document.querySelector("#profile-dialog");
const profileForm = document.querySelector("#profile-form");
const newProfile = document.querySelector("#new-profile");
const cancelProfile = document.querySelector("#cancel-profile");
const saveProfile = document.querySelector("#save-profile");
const toggleProfilePassword = document.querySelector("#toggle-profile-password");

function showProfilePassword(visible) {
  profileForm.elements.password.type = visible ? "text" : "password";
  toggleProfilePassword.textContent = visible ? "Hide" : "Show";
  toggleProfilePassword.setAttribute("aria-label", visible ? "Hide password" : "Show password");
}

newProfile.addEventListener("click", () => {
  message("profile-message", "");
  profileDialog.returnValue = "";
  profileDialog.showModal();
});
toggleProfilePassword.addEventListener("click", () => {
  showProfilePassword(profileForm.elements.password.type === "password");
});
cancelProfile.addEventListener("click", () => profileDialog.close());
profileDialog.addEventListener("cancel", event => {
  if (saveProfile.disabled) event.preventDefault();
});
profileDialog.addEventListener("close", () => {
  profileForm.reset();
  showProfilePassword(false);
  if (profileDialog.returnValue === "saved") sourceProfile.focus();
  else newProfile.focus();
});

profileForm.addEventListener("submit", async event => {
  event.preventDefault();
  if (saveProfile.disabled) return;
  const values = Object.fromEntries(new FormData(profileForm));
  saveProfile.disabled = true;
  cancelProfile.disabled = true;
  saveProfile.textContent = "Testing…";
  document.querySelector("#profile-message").classList.remove("error");
  message("profile-message", "Checking the connection…");
  try {
    const profile = await api("/api/sources/postgres/profiles", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({...values, name: values.name.trim() || undefined,
        host: values.host.trim(), database: values.database.trim(), user: values.user.trim(),
        port: Number(values.port)}),
    });
    target.value = "";
    profileRequest++;
    const needsProfiles = sourceProfile.disabled;
    if (needsProfiles) sourceProfile.replaceChildren();
    if (![...sourceProfile.options].some(option => option.value === profile.name)) {
      sourceProfile.add(new Option(profile.name, profile.name));
    }
    sourceProfile.value = profile.name;
    sourceProfile.disabled = false;
    void loadSources();
    if (needsProfiles) void loadProfiles();
    message("profile-feedback", `Connected to ${profile.name}.`);
    profileDialog.close("saved");
  } catch (error) {
    document.querySelector("#profile-message").classList.add("error");
    message("profile-message", error.message);
  } finally {
    saveProfile.disabled = false;
    cancelProfile.disabled = false;
    saveProfile.textContent = "Test and save";
  }
});

sourceProfile.addEventListener("change", () => {
  message("profile-feedback", "");
  target.value = "";
  void loadSources();
});

source.addEventListener("change", () => {
  submit.disabled = submitting || source.value === "";
  if (source.value === "") return;
  const name = sources[source.value].table.toLowerCase().replace(/[^a-z0-9_]+/g, "_");
  target.value = (/^[a-z]/.test(name) ? name : `table_${name}`).slice(0, 63);
});

form.addEventListener("submit", async event => {
  event.preventDefault();
  if (submitting || source.value === "") return;
  submitting = true;
  submit.disabled = true;
  message("run-message", "Submitting…");
  try {
    const {schema, table} = sources[source.value];
    const run = await api("/api/runs", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({
        source_profile: sourceProfile.value, source_schema: schema,
        source_table: table, target_table: target.value,
      }),
    });
    message("run-message", `Run ${run.id.slice(0, 8)} queued.`);
    await refresh();
  } catch (error) {
    message("run-message", error.message);
  } finally {
    submitting = false;
    submit.disabled = source.value === "";
  }
});

function cell(row, value) {
  const td = row.insertCell();
  td.textContent = value;
  td.title = value;
  return td;
}

async function loadRuns() {
  const table = document.querySelector("#runs");
  try {
    const jobs = await api("/api/runs");
    const body = document.createElement("tbody");
    for (const job of jobs) {
      const row = body.insertRow();
      const sourceName = `${job.source_schema}.${job.source_table}`;
      cell(row, job.source_profile ? `${job.source_profile} / ${sourceName}` : sourceName);
      cell(row, job.target_table);
      const statusCell = cell(row, "");
      const status = document.createElement("span");
      status.className = `status ${job.status}`;
      status.textContent = job.status;
      statusCell.append(status);
      if (job.error) {
        const error = document.createElement("p");
        error.className = "error";
        error.textContent = job.error;
        statusCell.append(error);
      }
      cell(row, new Date(job.submitted_at).toLocaleString());
      cell(row, job.id.slice(0, 8)).title = job.id;
    }
    table.tBodies[0].replaceWith(body);
    table.hidden = jobs.length === 0;
    message("history-message", jobs.length ? "" : "No runs submitted yet.");
    return jobs;
  } catch (error) {
    message("history-message", error.message);
    return null;
  }
}

function renderDeltaList() {
  deltaList.replaceChildren();
  for (const name of deltaNames) {
    const button = document.createElement("button");
    button.textContent = name;
    button.setAttribute("aria-pressed", String(name === selectedTable));
    button.addEventListener("click", () => {
      selectedTable = name;
      for (const item of deltaList.children) item.setAttribute("aria-pressed", String(item === button));
      void loadPreview(name);
    });
    deltaList.append(button);
  }
}

async function loadDeltaTables() {
  try {
    const tables = await api("/api/delta/tables");
    const names = tables.map(table => table.name);
    if (JSON.stringify(names) !== JSON.stringify(deltaNames)) {
      deltaNames = names;
      renderDeltaList();
    }
    message("table-count", names.length ? String(names.length) : "");
    message("delta-message", names.length ? "" : "Run a refresh to create your first Delta table.");
  } catch (error) {
    message("delta-message", error.message);
  }
}

function previewRows(data) {
  const table = document.createElement("table");
  const header = table.createTHead().insertRow();
  for (const column of data.columns) {
    const th = document.createElement("th");
    th.scope = "col";
    th.textContent = column.name;
    const type = document.createElement("small");
    type.textContent = column.type;
    th.append(type);
    header.append(th);
  }
  const body = table.createTBody();
  for (const row of data.rows) {
    const tr = body.insertRow();
    for (const [index, {name}] of data.columns.entries()) {
      const value = Array.isArray(row) ? row[index] : Object.hasOwn(row, name) ? row[name] : null;
      cell(tr, typeof value === "string" ? value : JSON.stringify(value));
    }
  }
  return table;
}

async function loadPreview(name) {
  const version = ++previewRequest;
  const output = document.querySelector("#preview-data");
  preview.hidden = false;
  output.replaceChildren();
  message("preview-title", name);
  message("preview-message", "Loading rows…");
  try {
    const data = await api(`/api/delta/tables/${encodeURIComponent(name)}?limit=25`);
    if (version !== previewRequest) return;
    output.replaceChildren(previewRows(data));
    message("preview-message", data.rows.length ? `Showing ${data.rows.length} rows` : "This table is empty.");
  } catch (error) {
    if (version === previewRequest) message("preview-message", error.message);
  }
}

async function refresh() {
  const [jobs] = await Promise.all([loadRuns(), loadDeltaTables()]);
  document.dispatchEvent(new CustomEvent("workspace:refresh", {detail: jobs}));
  if (jobs && selectedTable) {
    const success = jobs.find(job => job.target_table === selectedTable && job.status === "succeeded");
    if (success && success.id !== lastSuccess) {
      lastSuccess = success.id;
      void loadPreview(selectedTable);
    }
  }
}

async function poll() {
  await refresh();
  setTimeout(poll, 2500);
}

void loadProfiles();
void poll();
