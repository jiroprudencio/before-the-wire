"use strict";

const el = (id) => document.getElementById(id);
const number = new Intl.NumberFormat("en-SG");
const money = (value) => "S$" + new Intl.NumberFormat("en-SG", {
  maximumFractionDigits: 2,
}).format(value ?? 0);
const clock = new Intl.DateTimeFormat("en-GB", { timeStyle: "medium", hourCycle: "h23" });
const modeLabel = (mode) => mode === "live" ? "Live Confluent" : "Local rehearsal";
const labels = { idle: "Ready", processing: "Checking", held: "Hold active", verified: "Verified" };
const tiles = Array.from({ length: 100 }, () => {
  const tile = document.createElement("span");
  tile.className = "tile";
  el("grid").append(tile);
  return tile;
});

let state = null;
let busy = false;
let connected = false;
let ws = null;
let pollBusy = false;
let supplierSignature = "";
let formInitialised = false;
let eventSignature = "";
let lastServerUpdate = 0;
let lineageRunId = null;
let lineageRequest = null;

function text(id, value) {
  const node = el(id);
  const next = String(value ?? "–");
  if (node.textContent !== next) node.textContent = next;
}

function reportError(message = "") {
  text("error", message);
  el("error").hidden = !message;
}

function configureForm(snapshot) {
  const suppliers = snapshot.suppliers ?? [];
  const signature = JSON.stringify(suppliers);
  if (suppliers.length && signature !== supplierSignature) {
    const previous = el("supplier").value;
    el("supplier").replaceChildren(...suppliers.map(({ id, name }) => new Option(name, id)));
    if (suppliers.some((supplier) => supplier.id === previous)) el("supplier").value = previous;
    supplierSignature = signature;
  }
  if (!formInitialised && suppliers.length) {
    if (snapshot.run_id) {
      el("supplier").value = snapshot.supplier_id;
      el("batch").value = String(snapshot.total);
      el("mode").value = snapshot.mode;
    } else if (snapshot.live_available === true) {
      el("mode").value = "live";
    }
    formInitialised = true;
  }
  const locked = busy || snapshot.status === "processing" || !suppliers.length;
  ["supplier", "batch", "mode", "launch"].forEach((id) => { el(id).disabled = locked; });
  el("launch").firstChild.textContent = snapshot.status === "processing" ? "Checking batch " : "Start batch ";
}

function showConnection() {
  el("mode-indicator").textContent = connected
    ? (state?.run_id ? modeLabel(state.mode) : "Control room online")
    : "Reconnecting…";
  document.querySelector(".signal").classList.toggle("offline", !connected);
}

function showLedger(snapshot) {
  const total = snapshot.total || 0;
  const released = snapshot.released || 0;
  const held = snapshot.held || 0;
  const group = Math.max(1, Math.ceil(total / tiles.length));
  const checked = released + held;
  tiles.forEach((tile, index) => {
    const start = index * group;
    const end = Math.min((index + 1) * group, total);
    let colour = "";
    if (total && start < checked && start < total) {
      if (held > 0 && start < checked && end > released) colour = " held";
      else colour = end <= released ? " released" : " partial";
    }
    if (tile.className !== "tile" + colour) tile.className = "tile" + colour;
  });
  text("grid-key", group === 1 ? "Each tile represents one payment." : "Each tile represents " + group + " payments. A striped tile includes a hold.");
  text("ledger-tally", number.format(checked) + " / " + number.format(total) + " checked");
  text("ledger-state", labels[snapshot.status] ?? snapshot.status);
  el("ledger-state").className = "pill" + (held ? " attention" : snapshot.status === "verified" ? " success" : "");
  const description = {
    idle: "Start a batch to see each payment clear the gate.",
    processing: "Checking beneficiary versions before each release.",
    held: number.format(released) + " cleared. " + number.format(held) + " held for independent verification.",
    verified: "The verified payment cleared the gate.",
  };
  text("ledger-description", description[snapshot.status] ?? "Reading the payment ledger.");
  const elapsed = Number(snapshot.elapsed_ms);
  text("batch-clock", "Ledger check · " + (snapshot.elapsed_ms != null && Number.isFinite(elapsed) ? (elapsed < 1000 ? elapsed.toFixed(1) + " ms" : (elapsed / 1000).toFixed(2) + " s") : "–"));
}

function showEvents(events) {
  const signature = JSON.stringify(events);
  if (eventSignature === signature) return;
  eventSignature = signature;
  if (!events.length) {
    const empty = document.createElement("li");
    empty.className = "empty-event";
    empty.textContent = "Events will appear as the batch runs.";
    el("events").replaceChildren(empty);
    return;
  }
  const sorted = [...events].reverse().sort((a, b) => Date.parse(b.time) - Date.parse(a.time));
  const rows = sorted.map((event) => {
    const row = document.createElement("li");
    const time = document.createElement("time");
    const point = document.createElement("i");
    const message = document.createElement("span");
    const date = new Date(event.time);
    time.textContent = Number.isNaN(date.valueOf()) ? "–" : clock.format(date);
    if (!Number.isNaN(date.valueOf())) time.dateTime = date.toISOString();
    point.className = "event-pin" + (/hold|change|exception/i.test(event.kind) ? " caution" : "");
    point.setAttribute("aria-hidden", "true");
    message.textContent = event.message;
    row.append(time, point, message);
    return row;
  });
  el("events").replaceChildren(...rows);
}

function showLineageScope(snapshot) {
  const panel = el("lineage");
  const run = snapshot.mode === "live" ? snapshot.run_id : null;
  if (!panel.hidden && run === lineageRunId) return;

  panel.hidden = false;
  lineageRunId = run;
  lineageRequest?.abort();
  lineageRequest = null;
  el("lineage-body").setAttribute("aria-busy", "false");
  el("lineage-provenance").hidden = true;
  el("lineage-flows").replaceChildren();
  el("lineage-console").hidden = true;
  el("lineage-console").removeAttribute("href");
  el("lineage-refresh").hidden = !run;
  el("lineage-refresh").disabled = false;
  text("lineage-scope", run ? "Kafka findings topic" : "Live runs only");
  text("lineage-status", run
    ? "Inspect the upstream data flow for btw_findings."
    : "Start a batch in Live Confluent mode to inspect the findings topic in your cluster.");
  if (run && panel.open) loadLineage();
}

function lineageNode(node) {
  const card = document.createElement("div");
  const type = document.createElement("span");
  const name = document.createElement("code");
  card.className = "lineage-node";
  type.textContent = node.type;
  name.textContent = node.name;
  card.append(type, name);
  return card;
}

function showLineageGraph(nodes, edges) {
  const byId = new Map(nodes.map(node => [node.id, node]));
  const paths = edges.filter(edge => byId.has(edge.source) && byId.has(edge.target))
    .map(edge => [edge.source, edge.target]);
  if (paths.length === 2) {
    const [first, second] = paths;
    if (first[1] === second[0]) paths.splice(0, 2, [...first, second[1]]);
    else if (second[1] === first[0]) paths.splice(0, 2, [...second, first[1]]);
  }
  const connected = new Set(paths.flat());
  for (const node of nodes) {
    if (!connected.has(node.id)) paths.push([node.id]);
  }
  const rows = paths.map(path => {
    const row = document.createElement("li");
    path.forEach((id, i) => {
      if (i > 0) {
        const arrow = document.createElement("span");
        arrow.className = "lineage-arrow";
        arrow.textContent = "→";
        arrow.setAttribute("aria-label", "flows to");
        row.append(arrow);
      }
      row.append(lineageNode(byId.get(id)));
    });
    return row;
  });
  el("lineage-flows").replaceChildren(...rows);
}

async function loadLineage() {
  if (!lineageRunId) return;
  lineageRequest?.abort();
  const controller = new AbortController();
  lineageRequest = controller;
  const body = el("lineage-body");
  const link = el("lineage-console");
  const button = el("lineage-refresh");
  body.setAttribute("aria-busy", "true");
  button.disabled = true;
  text("lineage-status", "Reading topic lineage from Confluent Cloud…");
  el("lineage-provenance").hidden = true;
  el("lineage-flows").replaceChildren();
  link.hidden = true;
  link.removeAttribute("href");
  try {
    const result = await request("/api/lineage", { signal: controller.signal });
    if (controller !== lineageRequest) return;
    text("lineage-status", result.message);
    if (result.status === "available" && result.nodes.length) {
      const provenance = result.source === "flink_sql" ? "Deployed Flink SQL" : "Pipeline resources";
      text("lineage-provenance", provenance);
      el("lineage-provenance").hidden = false;
      showLineageGraph(result.nodes, result.edges);
    }
    if (result.console_url) {
      const url = new URL(result.console_url);
      if (url.origin === "https://confluent.cloud" && !url.username && !url.password) {
        link.href = url.href;
        link.hidden = false;
      }
    }
  } catch {
    if (controller === lineageRequest) {
      text("lineage-status", "The lineage service could not be reached. Refresh to try again.");
    }
  } finally {
    if (controller === lineageRequest) {
      body.setAttribute("aria-busy", "false");
      button.disabled = false;
      lineageRequest = null;
    }
  }
}

function showCase(snapshot) {
  const invoice = snapshot.invoice;
  const agent = snapshot.agent ?? {};
  const verified = snapshot.status === "verified";
  const open = Boolean(invoice && (snapshot.held || verified || ["pending", "complete", "unavailable"].includes(agent.status)));
  el("empty-case").hidden = open;
  el("case").hidden = !open;
  text("case-state", verified ? "Verified" : open ? "Needs review" : "Standby");
  el("case-state").className = "pill" + (verified ? " success" : open ? " attention" : "");
  text("review-description", open ? snapshot.supplier_name : "Supplier change investigation");
  if (!open) return;
  text("note", invoice.request_text ? "“" + invoice.request_text + "”" : "Waiting for the incoming supplier note.");
  text("invoice-id", invoice.id);
  const approved = invoice.approved_version;
  const current = invoice.current_version;
  text("versions", approved != null && current != null ? "Approved v" + approved + " / current v" + current : "Awaiting versions");
  const receipt = agent.mcp_query_confirmed && agent.mcp_receipt;
  text("agent-source", receipt ? "MCP " + receipt.tool + " · " + receipt.latency_ms + " ms" : snapshot.mode === "live" ? "Confluent Streaming Agent" : "Local rehearsal");
  el("agent-source").classList.toggle("confirmed", Boolean(receipt));
  const messages = {
    idle: "Waiting for the payment gate to report an exception.",
    pending: "Looking up supplier and invoice context for the changed beneficiary.",
    unavailable: "The agent could not complete its review. The payment gate retains the hold.",
    complete: "Investigation complete.",
  };
  text("finding", agent.summary || messages[agent.status] || "Waiting for a finding.");
  const evidence = Array.isArray(agent.evidence) ? agent.evidence : [];
  el("evidence").replaceChildren(...evidence.map((item) => {
    const li = document.createElement("li");
    li.textContent = typeof item === "string" ? item : JSON.stringify(item);
    return li;
  }));
  el("verify").hidden = !(snapshot.status === "held" && snapshot.held > 0);
  el("verify").disabled = busy;
  text("verification-detail", verified
    ? "Independent verification recorded for this beneficiary version."
    : snapshot.status === "held" ? "Simulates confirmation through the supplier’s trusted contact for v" + current + "." : "");
}

function render(snapshot) {
  if (!snapshot || typeof snapshot.status !== "string") return;
  state = snapshot;
  configureForm(snapshot);
  showConnection();
  const id = snapshot.run_id ? String(snapshot.run_id) : "Awaiting run";
  text("run-id", id.length > 20 ? id.slice(0, 12) + "…" : id);
  el("run-id").title = id;
  text("held-amount", money(snapshot.held_amount));
  text("released", number.format(snapshot.released || 0));
  text("held", number.format(snapshot.held || 0));
  text("pending", number.format(snapshot.pending || 0));
  text("exposure-foot", snapshot.status === "verified" && snapshot.exposure_amount
    ? money(snapshot.exposure_amount) + " verified for release" : "Singapore dollars");
  showLedger(snapshot);
  showEvents(snapshot.events ?? []);
  showCase(snapshot);
  showLineageScope(snapshot);
}

async function request(path, options) {
  const response = await fetch(path, { cache: "no-store", ...options });
  if (!response.ok) {
    const problem = await response.json().catch(() => ({}));
    const detail = typeof problem.detail === "string" ? problem.detail : "HTTP " + response.status;
    throw new Error(detail);
  }
  return response.json();
}

async function refresh() {
  if (pollBusy) return;
  pollBusy = true;
  const started = performance.now();
  try {
    const update = await request("/api/state");
    connected = true;
    if (lastServerUpdate <= started) { lastServerUpdate = performance.now(); render(update); }
    showConnection();
  } catch {
    connected = false;
    showConnection();
  } finally {
    pollBusy = false;
  }
}

function subscribe() {
  ws = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/ws");
  ws.addEventListener("message", (message) => {
    try {
      const snapshot = JSON.parse(message.data);
      connected = true;
      lastServerUpdate = performance.now();
      render(snapshot);
    } catch {
      refresh();
    }
  });
  ws.addEventListener("open", () => { connected = true; showConnection(); refresh(); });
  ws.addEventListener("close", () => {
    connected = false;
    showConnection();
    refresh();
    setTimeout(subscribe, 2000);
  });
  ws.addEventListener("error", () => ws.close());
}

async function action(path, payload) {
  if (busy) return;
  busy = true;
  reportError();
  if (state) render(state);
  try {
    await request(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload) });
    await refresh();
  } catch (error) {
    reportError("Action failed. " + error.message);
    await refresh();
  } finally {
    busy = false;
    if (state) render(state);
  }
}

el("lineage").addEventListener("toggle", () => {
  if (el("lineage").open) loadLineage();
});
el("lineage-refresh").addEventListener("click", loadLineage);
el("scenario").addEventListener("submit", (event) => {
  event.preventDefault();
  action("/api/runs", {
    supplier_id: el("supplier").value, count: Number(el("batch").value), mode: el("mode").value,
  });
});
el("verify").addEventListener("click", () => {
  if (state?.status === "held" && state.invoice) {
    action("/api/runs/" + encodeURIComponent(state.run_id) + "/verify", { version: state.invoice.current_version });
  }
});
el("ledger-state").setAttribute("aria-live", "polite");
el("case-state").setAttribute("aria-live", "polite");
refresh();
subscribe();
setInterval(() => { if (ws?.readyState !== WebSocket.OPEN) refresh(); }, 1500);