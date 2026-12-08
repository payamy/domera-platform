const lineageOutput = document.querySelector("#lineage-output");
let lineageEdges = [];
let lineageVersion = 0;
let lineagePreviewVersion = 0;
let lastLineageGraph = "";

async function loadLineage() {
  const version = ++lineageVersion;
  try {
    const edges = await api("/api/lineage");
    if (version !== lineageVersion) return;
    lineageEdges = edges;
    const tables = [...new Set([...deltaNames, ...edges.map(edge => edge.output)])].sort();
    const signature = JSON.stringify([tables, edges]);
    if (signature === lastLineageGraph) return;
    lastLineageGraph = signature;
    setOptions(lineageOutput, tables.map(name => [name, name]), "All tables");
    renderLineage();
  } catch (error) {
    if (version === lineageVersion) message("lineage-message", error.message);
  }
}

async function previewLineage(node) {
  const version = ++lineagePreviewVersion;
  const panel = document.querySelector("#lineage-preview");
  const content = document.querySelector("#lineage-preview-data");
  panel.hidden = false;
  content.replaceChildren();
  message("lineage-preview-title", node.label);
  message("lineage-preview-message", "Loading rows…");
  if (node.planned && !deltaNames.includes(node.label)) {
    message("lineage-preview-message", "Build this model to preview its records.");
    return;
  }
  const path = node.source
    ? "/api/sources/postgres/preview?" + new URLSearchParams(node.source)
    : "/api/delta/tables/" + encodeURIComponent(node.label);
  try {
    const data = await api(path);
    if (version !== lineagePreviewVersion) return;
    content.append(previewRows(data));
    message("lineage-preview-message", data.rows.length ? `Showing ${data.rows.length} rows` : "This table is empty.");
  } catch (error) {
    if (version === lineagePreviewVersion) message("lineage-preview-message", error.message);
  }
}

function graphElement(tag, attributes = {}, label = "") {
  const element = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [name, value] of Object.entries(attributes)) element.setAttribute(name, value);
  element.textContent = label;
  return element;
}

function renderLineage() {
  const container = document.querySelector("#lineage-graph");
  const output = lineageOutput.value;
  const incoming = new Map();
  for (const edge of lineageEdges) {
    if (!incoming.has(edge.output)) incoming.set(edge.output, []);
    incoming.get(edge.output).push(edge);
  }

  const targets = output ? [output] : [...new Set([...incoming.keys(), ...deltaNames])];
  container.hidden = targets.length === 0;
  container.replaceChildren();
  if (!targets.length) {
    message("lineage-message", "No lineage or tables yet.");
    return;
  }
  const deltaNode = label => ({
    label, kind: label.split(".")[0], depth: 0, remaining: 0,
    planned: incoming.get(label)?.some(edge => edge.state === "planned"),
  });
  const queue = targets.map(deltaNode);
  const nodes = new Map(queue.map(node => [JSON.stringify(node.label), node]));
  const links = [];
  for (const node of queue) {
    if (node.kind === "PostgreSQL") continue;
    for (const edge of incoming.get(node.label) || []) {
      const key = JSON.stringify(edge.source
        ? [edge.source.profile, edge.source.schema, edge.source.table] : edge.input);
      if (!nodes.has(key)) {
        const {profile, schema, table} = edge.source || {};
        const input = edge.source ? {
          label: `${profile} / ${schema}.${table}`, kind: "PostgreSQL",
          source: edge.source, remaining: 0,
        } : deltaNode(edge.input);
        input.depth = node.depth + 1;
        nodes.set(key, input);
        queue.push(input);
      }
      const input = nodes.get(key);
      input.remaining++;
      links.push({input, output: node, state: edge.state});
      (node.inputs ??= []).push(input);
    }
  }

  // Put shared inputs to the left of every consumer in acyclic lineage.
  const ready = queue.filter(node => node.remaining === 0);
  for (const node of ready) {
    for (const input of node.inputs || []) {
      input.depth = Math.max(input.depth, node.depth + 1);
      if (--input.remaining === 0) ready.push(input);
    }
  }

  const maxDepth = queue.reduce((max, node) => Math.max(max, node.depth), 0);
  const columns = new Map();
  const width = 294;
  const height = 58;
  let rows = 0;
  for (const node of queue) {
    const row = columns.get(node.depth) || 0;
    node.x = 16 + (maxDepth - node.depth) * (width + 72);
    node.y = 30 + row * (height + 32);
    columns.set(node.depth, row + 1);
    rows = Math.max(rows, row + 1);
  }

  const graph = graphElement("svg", {
    width: 32 + width + maxDepth * (width + 72),
    height: 24 + rows * (height + 32),
    role: "group", "aria-labelledby": "lineage-title lineage-description",
  });
  const relationships = links.map(link =>
    `${link.input.label} → ${link.output.label} (${link.state})`).join("; ");
  graph.append(
    graphElement("title", {id: "lineage-title"}, output ? `Upstream lineage for ${output}` : "Warehouse lineage"),
    graphElement("desc", {id: "lineage-description"}, relationships || "No upstream lineage recorded."),
  );
  for (const state of ["materialized", "planned"]) {
    const marker = graphElement("marker", {
      id: `lineage-arrow-${state}`, markerWidth: 8, markerHeight: 8,
      refX: 7, refY: 4, orient: "auto",
    });
    marker.append(graphElement("path", {d: "M0 0 L8 4 L0 8 Z", class: `lineage-arrow ${state}`}));
    graph.append(marker);
  }

  for (const {input, output: consumer, state} of links) {
    const x1 = input.x + width;
    const x2 = consumer.x;
    const y1 = input.y + height / 2;
    const y2 = consumer.y + height / 2;
    const middle = (x1 + x2) / 2;
    const d = x1 < x2
      ? `M${x1} ${y1} C${middle} ${y1}, ${middle} ${y2}, ${x2} ${y2}`
      : `M${x1} ${y1} H${x1 + 16} V${consumer.y - 12} H${x2 - 12} V${y2} H${x2}`;
    graph.append(graphElement("path", {
      d, class: `lineage-edge ${state}`, "marker-end": `url(#lineage-arrow-${state})`,
    }));
  }

  for (const node of queue) {
    const group = graphElement("g", {
      class: node.label === output ? "lineage-node selected" : "lineage-node",
      transform: `translate(${node.x} ${node.y})`,
      tabindex: 0, role: "button", "aria-label": `Preview ${node.label}`,
    });
    const label = graphElement("text", {x: 12, y: 43, class: "lineage-label"}, node.label);
    group.append(
      graphElement("title", {}, `${node.kind} · ${node.label}`),
      graphElement("rect", {width, height, rx: 8}),
      graphElement("text", {x: 12, y: 21, class: "lineage-kind"}, node.kind),
      label,
    );
    group.addEventListener("click", () => void previewLineage(node));
    group.addEventListener("keydown", event => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        void previewLineage(node);
      }
    });
    graph.append(group);
  }

  container.append(graph);
  for (const label of graph.querySelectorAll(".lineage-label")) {
    if (label.getComputedTextLength() <= width - 24) continue;
    const characters = Array.from(label.textContent);
    do {
      characters.pop();
      label.textContent = characters.join("") + "…";
    } while (label.getComputedTextLength() > width - 24 && characters.length);
  }

  message("lineage-message", links.length
    ? "Select a table to preview its records. Solid arrows show materialized inputs. Dashed arrows show planned inputs."
    : "No upstream lineage recorded for this table.");
}

lineageOutput.addEventListener("change", renderLineage);
document.addEventListener("workspace:refresh", () => {
  if (location.hash === "#lineage") void loadLineage();
});
