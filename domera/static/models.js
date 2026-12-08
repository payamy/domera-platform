const modelTab = document.querySelector("#models");
const modelForm = document.querySelector("#model-form");
const layerField = document.querySelector("#model-layer");
const nameField = document.querySelector("#model-name");
const languageField = document.querySelector("#model-language");
const codeField = document.querySelector("#model-code");
const inputRows = document.querySelector("#model-inputs");
let models = [];
let modelRuns = [];
let lastModelRefresh = "";

function setOptions(select, options, placeholder, current = select.value) {
  select.replaceChildren(new Option(placeholder, ""));
  for (const [value, label] of options) select.add(new Option(label, value));
  select.value = options.some(([value]) => value === current) ? current : "";
}

function inputChoices() {
  const available = new Set(deltaNames);
  return [...new Set([...deltaNames, ...models.map(model => model.target_table)])]
    .sort()
    .map(name => [name, available.has(name) ? name : `${name} (build first)`]);
}

function updateInputChoices() {
  for (const select of inputRows.querySelectorAll("select")) {
    const choices = inputChoices();
    if (select.value && !choices.some(([name]) => name === select.value)) {
      choices.push([select.value, `${select.value} (unavailable)`]);
    }
    setOptions(select, choices, "Select a Delta table");
  }
}

function addBinding(alias = "", table = "") {
  const row = document.createElement("div");
  row.className = "model-binding";
  const inputAlias = document.createElement("input");
  inputAlias.placeholder = "Alias";
  inputAlias.setAttribute("aria-label", "Input alias");
  inputAlias.pattern = "[a-z][a-z0-9_]{0,62}";
  inputAlias.required = true;
  inputAlias.value = alias;
  const inputTable = document.createElement("select");
  inputTable.setAttribute("aria-label", "Delta table");
  inputTable.required = true;
  const choices = inputChoices();
  if (table && !choices.some(([name]) => name === table)) choices.push([table, `${table} (unavailable)`]);
  setOptions(inputTable, choices, "Select a Delta table", table);
  inputTable.addEventListener("change", () => {
    if (inputAlias.value || !inputTable.value) return;
    const name = inputTable.value.toLowerCase().replace(/[^a-z0-9_]+/g, "_");
    inputAlias.value = (/^[a-z]/.test(name) ? name : `input_${name}`).slice(0, 63);
  });
  const remove = document.createElement("button");
  remove.type = "button";
  remove.className = "secondary";
  remove.textContent = "Remove";
  remove.addEventListener("click", () => {
    row.remove();
    if (!inputRows.children.length) addBinding();
  });
  row.append(inputAlias, inputTable, remove);
  inputRows.append(row);
}

function languageHelp() {
  if (languageField.value === "sql") {
    codeField.placeholder = "SELECT * FROM orders WHERE status = 'paid'";
    message("model-help", "Use one SELECT query. CTEs, joins, and aggregations are supported.");
  } else {
    codeField.placeholder = 'result = orders.filter(F.col("status") == "paid")';
    message("model-help", "Use bound aliases as DataFrames and F for Spark functions. Assign the final DataFrame to result.");
  }
}

function editModel(model = null) {
  modelForm.reset();
  layerField.value = model?.layer || "silver";
  nameField.value = model?.name || "";
  layerField.disabled = Boolean(model);
  nameField.readOnly = Boolean(model);
  languageField.value = model?.language || "sql";
  codeField.value = model?.code || "";
  inputRows.replaceChildren();
  for (const [alias, table] of Object.entries(model?.inputs || {})) addBinding(alias, table);
  if (!inputRows.children.length) addBinding();
  message("model-title", model ? `${model.layer} / ${model.name}` : "New model");
  message("model-message", "");
  languageHelp();
}

function previewModel(target) {
  location.hash = "ingestion";
  selectedTable = target;
  renderDeltaList();
  void loadPreview(target);
}

function renderModels() {
  const list = document.querySelector("#saved-models");
  list.replaceChildren();
  message("saved-model-message", models.length ? "" : "No models saved yet.");
  let previousLayer;
  for (const model of models) {
    if (model.layer !== previousLayer) {
      const heading = document.createElement("h3");
      heading.className = "layer-heading";
      heading.textContent = model.layer;
      list.append(heading);
      previousLayer = model.layer;
    }
    const row = document.createElement("div");
    row.className = "saved-model";
    const name = document.createElement("button");
    name.type = "button";
    name.className = "text-button";
    name.textContent = model.name;
    name.addEventListener("click", () => {
      editModel(model);
      codeField.focus();
    });
    const details = document.createElement("small");
    const run = modelRuns.find(item => item.target_table === model.target_table);
    const exists = deltaNames.includes(model.target_table);
    details.textContent = `${model.language === "sql" ? "SQL" : "PySpark"} · ${run?.status || (exists ? "built" : "saved")}`;
    row.append(name, details);
    if (run?.error) {
      const error = document.createElement("p");
      error.className = "error";
      error.textContent = run.error;
      row.append(error);
    }
    if (exists) {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "secondary";
      button.textContent = "Preview";
      button.addEventListener("click", () => previewModel(model.target_table));
      row.append(button);
    }
    list.append(row);
  }
}

async function loadModelWorkspace() {
  try {
    models = await api("/api/models");
    models.sort((a, b) => a.layer.localeCompare(b.layer) || a.name.localeCompare(b.name));
    updateInputChoices();
    renderModels();
  } catch (error) {
    message("saved-model-message", error.message);
  }
}

modelForm.addEventListener("submit", async event => {
  event.preventDefault();
  const entries = Array.from(inputRows.children, row => [row.querySelector("input").value, row.querySelector("select").value]);
  if (new Set(entries.map(([alias]) => alias)).size !== entries.length) {
    message("model-message", "Use a different alias for each input.");
    return;
  }
  const action = event.submitter?.value;
  const buttons = modelForm.querySelectorAll("button");
  buttons.forEach(button => { button.disabled = true; });
  try {
    const model = await api("/api/models", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({
        layer: layerField.value, name: nameField.value, language: languageField.value,
        inputs: Object.fromEntries(entries), code: codeField.value,
      }),
    });
    editModel(model);
    message("model-message", `Saved ${model.target_table}.`);
    if (action === "build") {
      const run = await api(`/api/models/${model.target_table}/runs`, {method: "POST"});
      modelRuns = [run, ...modelRuns];
      message("model-message", `Build ${run.id.slice(0, 8)} queued. Check Saved models for status.`);
    }
    await loadModelWorkspace();
  } catch (error) {
    message("model-message", error.message);
  } finally {
    modelForm.querySelectorAll("button").forEach(button => { button.disabled = false; });
  }
});

function showWorkspace() {
  const section = ["#models", "#lineage", "#sql"].includes(location.hash) ? location.hash : "#ingestion";
  for (const link of document.querySelectorAll(".workspace-tabs a")) {
    const current = link.hash === section;
    document.querySelector(link.hash).hidden = !current;
    if (current) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  if (section === "#models") void loadModelWorkspace();
  if (section === "#lineage") void loadLineage();
  if (section === "#sql") renderSqlTables();
}

document.querySelector("#add-model-input").addEventListener("click", () => {
  if (inputRows.children.length < 20) addBinding();
});
document.querySelector("#new-model").addEventListener("click", () => {
  editModel();
  layerField.focus();
});
languageField.addEventListener("change", languageHelp);
window.addEventListener("hashchange", showWorkspace);
document.addEventListener("workspace:refresh", event => {
  if (event.detail) modelRuns = event.detail;
  const next = JSON.stringify([deltaNames, modelRuns.map(run => [run.id, run.status])]);
  if (modelTab.hidden || next === lastModelRefresh) return;
  lastModelRefresh = next;
  void loadModelWorkspace();
});
editModel();
showWorkspace();
