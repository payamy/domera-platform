const sqlForm = document.querySelector("#sql-form");
const sqlEditor = document.querySelector("#sql-query");
const sqlResults = document.querySelector("#sql-results");
const sqlTables = document.querySelector("#sql-tables");
let renderedSqlTables = null;

function renderSqlTables() {
  const signature = JSON.stringify(deltaNames);
  if (signature === renderedSqlTables) return;
  renderedSqlTables = signature;
  sqlTables.replaceChildren();
  for (const layer of ["bronze", "silver", "gold"]) {
    const heading = document.createElement("h3");
    heading.textContent = layer[0].toUpperCase() + layer.slice(1);
    const list = document.createElement("div");
    list.className = "table-list";
    for (const table of deltaNames) {
      if (!table.startsWith(layer + ".")) continue;
      const name = table.slice(layer.length + 1);
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = name;
      button.setAttribute("aria-label", `Insert ${table}`);
      button.addEventListener("click", () => {
        const identifier = layer + ".`" + name.replaceAll("`", "``") + "`";
        if (!sqlEditor.value.trim()) {
          sqlEditor.value = `SELECT * FROM ${identifier}`;
        } else {
          sqlEditor.setRangeText(identifier, sqlEditor.selectionStart, sqlEditor.selectionEnd, "end");
        }
        sqlEditor.focus();
      });
      list.append(button);
    }
    if (!list.children.length) {
      const empty = document.createElement("p");
      empty.className = "hint";
      empty.textContent = "No tables";
      list.append(empty);
    }
    sqlTables.append(heading, list);
  }
}

sqlForm.addEventListener("submit", async event => {
  event.preventDefault();
  const button = sqlForm.querySelector("button");
  const query = sqlEditor.value.trim();
  if (button.disabled || !query) return;
  button.disabled = true;
  sqlResults.hidden = true;
  sqlResults.replaceChildren();
  message("sql-message", "Running query…");
  try {
    const result = await api("/api/sql", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({sql: query}),
    });
    sqlResults.append(previewRows(result));
    sqlResults.hidden = false;
    const count = result.rows.length;
    message("sql-message", result.truncated ? `Showing the first ${count} rows.` : `${count} ${count === 1 ? "row" : "rows"} returned.`);
  } catch (error) {
    message("sql-message", error.message);
  } finally {
    button.disabled = false;
  }
});

sqlEditor.addEventListener("keydown", event => {
  if (event.key === "Enter" && (event.ctrlKey || event.metaKey)) {
    event.preventDefault();
    sqlForm.requestSubmit();
  }
});

document.addEventListener("workspace:refresh", () => {
  if (location.hash === "#sql") renderSqlTables();
});
