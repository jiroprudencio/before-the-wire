"use strict";

const el = (id) => document.getElementById(id);
const number = new Intl.NumberFormat("en-SG");
const money = (value) => "S$" + new Intl.NumberFormat("en-SG", {
  maximumFractionDigits: 2,
}).format(value ?? 0);
const clock = new Intl.DateTimeFormat("en-GB", { timeStyle: "medium", hourCycle: "h23" });
const modeLabel = (mode) => mode === "live" ? "Live Confluent" : "Local rehearsal";
const labels = { idle: "Ready", processing: "Checking", held: "Hold active", verified: "Verified" };
const pageSize = 20;

let state = null;
let runId = new URLSearchParams(location.search).get("run_id");
let missingRun = false;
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
let releaseKey = "";
let releaseOffset = 0;
let releaseRequest = null;
let releaseRetry = false;

function text(id, value) {
  const node = el(id);
  const next = String(value ?? "–");
  if (node.textContent !== next) node.textContent = next;
}

function reportError(message = "") {
  const target = el("batch-dialog").open ? "batch-error" : "error";
  for (const id of ["batch-error", "error"]) {
    text(id, id === target ? message : "");
    el(id).hidden = id !== target || !message;
  }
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
    } else if (snapshot.live_available && snapshot.mcp_query_confirmed) {
      el("mode").value = "live";
    }
    formInitialised = true;
  }
  const liveOption = el("mode").querySelector('option[value="live"]');
  liveOption.disabled = !snapshot.live_available;
  liveOption.textContent = liveOption.disabled ? "Live Confluent (setup required)" : "Live Confluent";
  if (liveOption.disabled && el("mode").value === "live") el("mode").value = "local";
  text("mode-help", !snapshot.live_available
    ? "For live runs, start Docker with compose.yaml and compose.live.yaml, or set F1_CREDS to your Confluent credential card when running Python."
    : !snapshot.mcp_query_confirmed ? "Confluent credentials configured. Run cloud/smoke.py to check the connection and record a live MCP receipt." : "");
  el("mode-help").hidden = !el("mode-help").textContent;
  const locked = busy || snapshot.status === "processing" || !suppliers.length;
  el("open-batch").disabled = !suppliers.length;
  ["supplier", "batch", "mode", "launch"].forEach((id) => { el(id).disabled = locked; });
  text("launch", snapshot.status === "processing" ? "Checking batch…" : "Start batch");
}

function showConnection() {
  if (missingRun) {
    text("mode-indicator", "Batch unavailable");
    document.querySelector(".signal").classList.add("offline");
    return;
  }
  el("mode-indicator").textContent = connected
    ? (state?.run_id ? modeLabel(state.mode) : "Control room online")
    : "Reconnecting…";
  document.querySelector(".signal").classList.toggle("offline", !connected);
}

function showLedger(snapshot) {
  const total = snapshot.total || 0;
  const released = snapshot.released || 0;
  const held = snapshot.held || 0;
  const checked = released + held;
  text("ledger-tally", number.format(checked) + " / " + number.format(total) + " checked");
  text("ledger-state", labels[snapshot.status] ?? snapshot.status);
  const description = {
    idle: "Start a batch to see each payment clear the gate.",
    processing: "Checking beneficiary versions before each release.",
    held: number.format(released) + " cleared. " + number.format(held) + " held for independent verification.",
    verified: "The verified payment cleared the gate.",
  };
  text("ledger-description", description[snapshot.status] ?? "Reading the payment ledger.");
  const invoice = snapshot.invoice;
  const selected = invoice && (invoice.request_text || held || snapshot.status === "verified");
  el("ledger-empty").hidden = Boolean(selected);
  el("ledger-table").hidden = !selected;
  el("selected-payment").hidden = !selected;
  el("supplier-note").hidden = !invoice?.request_text;
  if (selected) {
    const status = held ? "held" : snapshot.status === "verified" ? "released" : "pending";
    el("selected-payment").dataset.status = status;
    text("payment-status", { held: "On hold", released: "Released", pending: "Pending" }[status]);
    text("payment-supplier", snapshot.supplier_name);
    text("invoice-id", invoice.id);
    text("payment-amount", money(invoice.amount));
    text("note", invoice.request_text);
  }
  showReleasedScope(snapshot);
  const elapsed = Number(snapshot.elapsed_ms);
  text("batch-clock", "Ledger check · " + (snapshot.elapsed_ms != null && Number.isFinite(elapsed) ? (elapsed < 1000 ? elapsed.toFixed(1) + " ms" : (elapsed / 1000).toFixed(2) + " s") : "–"));
}

function showReleasedScope(snapshot) {
  const count = snapshot.released || 0;
  const panel = el("released-payments");
  panel.hidden = !count;
  text("released-summary", number.format(count) + " released payment" + (count === 1 ? "" : "s"));
  const key = snapshot.run_id + "/" + count;
  if (releaseKey === key) return;
  releaseKey = key;
  releaseRequest?.abort();
  releaseRequest = null;
  releaseOffset = 0;
  releaseRetry = false;
  if (!count) panel.open = false;
  el("released-rows").replaceChildren();
  text("released-page", "");
  if (panel.open && count) loadReleased(0);
}

function releasedRow(payment) {
  const row = document.createElement("tr");
  const supplier = document.createElement("td");
  const name = document.createElement("strong");
  const invoice = document.createElement("code");
  name.textContent = payment.supplier_name;
  invoice.textContent = payment.id;
  supplier.append(name, invoice);
  const amount = document.createElement("td");
  amount.className = "amount";
  amount.textContent = money(payment.amount);
  row.append(supplier, amount);
  return row;
}

async function loadReleased(offset) {
  if (!state?.run_id || !state.released) return;
  releaseRequest?.abort();
  const controller = new AbortController();
  releaseRequest = controller;
  releaseOffset = offset;
  releaseRetry = false;
  el("released-rows").replaceChildren();
  el("released-prev").disabled = true;
  el("released-next").disabled = true;
  text("released-next", "Next");
  text("released-page", "Loading payments…");
  try {
    const path = "/api/runs/" + encodeURIComponent(state.run_id) + "/payments?offset=" + offset + "&limit=" + pageSize;
    const page = await request(path, { signal: controller.signal });
    if (releaseRequest !== controller) return;
    const end = offset + page.items.length;
    el("released-rows").replaceChildren(...page.items.map(releasedRow));
    text("released-page", page.items.length
      ? number.format(offset + 1) + "–" + number.format(end) + " of " + number.format(page.total)
      : "No released payments.");
    el("released-prev").disabled = offset === 0;
    el("released-next").disabled = end >= page.total;
  } catch {
    if (releaseRequest !== controller) return;
    releaseRetry = true;
    text("released-page", "Could not load released payments.");
    text("released-next", "Retry");
    el("released-next").disabled = false;
    el("released-prev").disabled = offset === 0;
  } finally {
    if (releaseRequest === controller) releaseRequest = null;
  }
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
  text("lineage-preview", "");
  el("lineage-recorded").hidden = Boolean(run);
  el("lineage-console").hidden = true;
  el("lineage-console").removeAttribute("href");
  el("lineage-refresh").hidden = !run;
  el("lineage-refresh").disabled = false;
  text("lineage-scope", run ? "Kafka findings topic" : "");
  text("lineage-status", run
    ? "Inspect the upstream data flow for btw_findings."
    : "The screenshot shows how a payment exception reached the Flink statement and findings topic in a recorded Confluent Cloud run.");
  if (run) loadLineage();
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
  if (paths.length === 1) text("lineage-preview", paths[0].map(id => byId.get(id).name).join(" → "));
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
  text("lineage-preview", "");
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

function showReceipt(receipt) {
  el("receipt").hidden = !receipt;
  const fields = el("receipt-fields");
  fields.replaceChildren();
  if (!receipt) return;
  const hasLatency = Number.isFinite(receipt.latency_ms);
  text("receipt-label", "MCP receipt · " + receipt.tool + (hasLatency ? " · " + receipt.latency_ms + " ms" : ""));
  const match = receipt.matched_invoice;
  const entries = [
    ["Tool", receipt.tool],
    ["Lookup time", hasLatency ? receipt.latency_ms + " ms" : null],
    ["Tool call ID", receipt.tool_call_id],
    ["Request ID", receipt.request_id],
    ["Returned invoice", match?.invoice_id],
    ["Returned supplier", match?.supplier_id],
    ["Approved at lookup", match?.approved_version != null ? "v" + match.approved_version : null],
    ["Current at lookup", match?.current_version != null ? "v" + match.current_version : null],
  ];
  for (const [label, value] of entries) {
    if (value == null) continue;
    const term = document.createElement("dt");
    const detail = document.createElement("dd");
    term.textContent = label;
    detail.textContent = value;
    fields.append(term, detail);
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
  text("review-description", open ? snapshot.supplier_name : "Supplier change investigation");
  if (!open) return;
  const approved = invoice.approved_version;
  const current = invoice.current_version;
  text("approved-version", approved != null ? "v" + approved : "–");
  text("current-version", current != null ? "v" + current : "–");
  text("current-version-label", verified ? "Current · verified" : "Current · unverified");
  el("current-record").classList.toggle("attention", !verified);
  const receipt = snapshot.mode === "live" && agent.mcp_query_confirmed === true && agent.mcp_receipt;
  text("agent-source", modeLabel(snapshot.mode));
  text("finding-title", verified ? "Investigation record" : "Agent finding");
  const messages = {
    idle: "Waiting for the payment gate to report an exception.",
    pending: "Looking up supplier and invoice context for the changed beneficiary.",
    unavailable: agent.summary || "The agent could not complete its review.",
    complete: "Investigation complete.",
  };
  const evidence = Array.isArray(agent.evidence) ? agent.evidence : [];
  const matched = agent.status === "complete" && invoice.shipment_ref && agent.summary &&
    (snapshot.mode === "local" || receipt) &&
    invoice.request_text?.toLowerCase().includes(invoice.shipment_ref.toLowerCase());
  text("finding", matched ? "The " + invoice.shipment_ref + " matches " + invoice.id + "." :
    messages[agent.status] || "Waiting for a finding.");
  let commentaryLabel = "Agent commentary";
  if (snapshot.mode === "local") commentaryLabel = "Rehearsal evidence";
  else if (!Object.hasOwn(agent, "kafka_finding")) commentaryLabel = "Agent commentary and archived notes";
  text("commentary-label", commentaryLabel);
  el("commentary").hidden = agent.status !== "complete" || !(agent.summary || evidence.length);
  text("commentary-summary", agent.summary);
  el("evidence").replaceChildren(...evidence.map((item) => {
    const li = document.createElement("li");
    li.textContent = item;
    return li;
  }));
  showReceipt(receipt);
  const kafka = agent.kafka_finding;
  el("kafka-finding").hidden = !kafka;
  if (kafka) text("kafka-finding", "Kafka finding · " + kafka.topic + " · partition " + kafka.partition + " · offset " + kafka.offset);
  el("verify").hidden = !(snapshot.status === "held" && snapshot.held > 0);
  el("verify").disabled = busy;
  text("verification-detail", verified
    ? "Callback confirmed for v" + current + ". Payment released."
    : snapshot.status === "held" ? "Call the supplier using the contact on file." : "");
  text("callback-contact", invoice.callback_ref || "");
  el("callback-contact").hidden = !invoice.callback_ref;
}

function render(snapshot) {
  if (!snapshot || typeof snapshot.status !== "string") return;
  if (state?.run_id !== snapshot.run_id) {
    el("commentary").open = false;
    el("receipt").open = false;
    el("released-payments").open = false;
  }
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
  el("pending-info").hidden = !snapshot.pending;
  text("total", number.format(snapshot.total || 0));
  text("exposure-foot", snapshot.status === "verified" && snapshot.exposure_amount
    ? money(snapshot.exposure_amount) + " released after callback" : "");
  el("exposure-foot").hidden = !el("exposure-foot").textContent;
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
    const error = new Error(detail);
    error.status = response.status;
    throw error;
  }
  return response.json();
}

function runUrl(id) {
  const url = new URL(location.href);
  url.searchParams.set("run_id", id);
  return url;
}

function showMissingRun() {
  missingRun = true;
  state = null;
  ws?.close();
  el("open-batch").disabled = true;
  el("verify").hidden = true;
  if (el("batch-dialog").open) el("batch-dialog").close();
  reportError("This batch could not be found in this ledger.");
  const link = document.createElement("a");
  link.href = location.pathname;
  link.textContent = "Return to the payment control room";
  el("error").append(" ", link);
  showConnection();
}

async function refresh() {
  if (pollBusy || missingRun) return;
  pollBusy = true;
  const started = performance.now();
  try {
    const path = runId === null ? "/api/state" : "/api/runs/" + encodeURIComponent(runId);
    const update = await request(path);
    if (runId === null && update.run_id) {
      runId = update.run_id;
      history.replaceState(null, "", runUrl(runId));
    }
    if (runId !== null && update.run_id !== runId) {
      showMissingRun();
      return;
    }
    connected = true;
    if (lastServerUpdate <= started) { lastServerUpdate = performance.now(); render(update); }
    showConnection();
    if (runId && !ws) subscribe();
  } catch (error) {
    if (runId !== null && error.status === 404) {
      showMissingRun();
      return;
    }
    connected = false;
    showConnection();
  } finally {
    pollBusy = false;
  }
}

function subscribe() {
  const url = new URL("/ws", location.href);
  url.protocol = location.protocol === "https:" ? "wss:" : "ws:";
  url.searchParams.set("run_id", runId);
  ws = new WebSocket(url);
  ws.addEventListener("message", (message) => {
    try {
      const snapshot = JSON.parse(message.data);
      if (missingRun || snapshot.run_id !== runId) return;
      connected = true;
      lastServerUpdate = performance.now();
      render(snapshot);
    } catch {
      refresh();
    }
  });
  ws.addEventListener("open", () => { connected = true; showConnection(); });
  ws.addEventListener("close", () => {
    ws = null;
    connected = false;
    showConnection();
  });
  ws.addEventListener("error", () => ws.close());
}

async function action(path, payload) {
  if (busy) return false;
  busy = true;
  reportError();
  if (state) render(state);
  try {
    const result = await request(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload) });
    if (path === "/api/runs") {
      location.assign(runUrl(result.run_id));
      return true;
    }
    await refresh();
    return true;
  } catch (error) {
    reportError("Action failed. " + error.message);
    await refresh();
    return false;
  } finally {
    busy = false;
    if (state) render(state);
  }
}

el("open-batch").addEventListener("click", () => {
  reportError();
  el("batch-dialog").showModal();
});
el("close-batch").addEventListener("click", () => el("batch-dialog").close());
el("released-payments").addEventListener("toggle", () => {
  if (el("released-payments").open && !releaseRequest && !el("released-rows").rows.length) loadReleased(0);
});
el("released-prev").addEventListener("click", () => loadReleased(Math.max(0, releaseOffset - pageSize)));
el("released-next").addEventListener("click", () => loadReleased(releaseRetry ? releaseOffset : releaseOffset + pageSize));
el("lineage-refresh").addEventListener("click", loadLineage);
el("scenario").addEventListener("submit", async (event) => {
  event.preventDefault();
  const started = await action("/api/runs", {
    supplier_id: el("supplier").value, count: Number(el("batch").value), mode: el("mode").value,
  });
  if (started && el("batch-dialog").open) el("batch-dialog").close();
});
el("verify").addEventListener("click", () => {
  if (state?.status === "held" && state.invoice) {
    action("/api/runs/" + encodeURIComponent(state.run_id) + "/verify", { version: state.invoice.current_version });
  }
});
el("ledger-state").setAttribute("aria-live", "polite");
el("case-state").setAttribute("aria-live", "polite");
el("open-batch").disabled = true;
if (["", ".", ".."].includes(runId)) showMissingRun();
else refresh();
// An empty landing page is a batch launcher. Only a pinned tab follows updates.
setInterval(() => { if ((!state || runId) && ws?.readyState !== WebSocket.OPEN) refresh(); }, 1500);
