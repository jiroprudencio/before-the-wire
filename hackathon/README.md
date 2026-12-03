# Before the Wire

Before the Wire gives an accounts payable operator one decision to make before a payment batch leaves. Choose a supplier and start the batch. Its beneficiary changes after invoice approval. The ledger holds the affected payment, clears the others, and sends the exception to a Confluent Streaming Agent. The operator can inspect the evidence and simulate a callback to the contact already on file.

All invoices, suppliers, transfers, and callback outcomes in the application are simulated. The exposure figure is the face value of invoices currently on hold.

## Run with Docker Compose

With [Docker Compose](https://docs.docker.com/compose/install/) installed and Docker running, run the following commands from the repository root.

```sh
cd hackathon
docker compose up --build -d
```

Open the [Docker payment control room](http://127.0.0.1:8021), select **Local rehearsal** and **Meridian Marine Supplies**, and start a batch of 100. You should see **99 released**, **1 held**, and **S$186,400** awaiting verification. Docker installs the locked Python dependencies during the build. Rehearsal works from a fresh clone with only Docker installed.

Run `docker compose logs -f app` to view logs and `docker compose down` to stop. The named volume keeps the SQLite ledger between runs. The dashboard binds to the loopback interface. Set `BTW_PORT` in your shell to choose a different host port.

### Use Live Confluent

Complete the [cloud deployment](cloud/README.md) first. From `hackathon/`, the live configuration mounts the adjacent workshop credential card as a read-only secret and uses a separate ledger volume. Set `F1_CREDS` to the absolute path of your card if you keep it elsewhere. On native Linux, run `export BTW_UID=$(id -u)` so the container can read your private card as its owner.

```sh
docker compose -f compose.yaml -f compose.live.yaml up --build -d
docker compose -f compose.yaml -f compose.live.yaml exec app python cloud/smoke.py
```

After the smoke check confirms a real MCP lookup, refresh the dashboard on port 8021 and select **Live Confluent**. Stop it with `docker compose -f compose.yaml -f compose.live.yaml down`. To return to rehearsal, start the base configuration again.

## Run with Python

Open PowerShell in `hackathon/`. Install [uv](https://docs.astral.sh/uv/getting-started/installation/) if needed.

```powershell
uv sync --locked
uv run --locked uvicorn app:app --host 127.0.0.1 --port 8020
```

Open [the payment control room](http://127.0.0.1:8020). **Local rehearsal** runs without credentials. For a cloud-backed investigation, complete the [Confluent setup](cloud/README.md) and select **Live Confluent**.

## Try a Payment Run

| Operator Action | What to Look For |
| --- | --- |
| Select Meridian Marine Supplies and start 100 payments. | The supplier note mentions a Tuas dry-dock delivery and omits the invoice number. |
| Inspect the payment ledger. | 99 payments clear. Invoice `INV-2048` accounts for S$186,400 of simulated exposure on hold. Its approval covers beneficiary version 1, and the current record is version 2. |
| Read the agent finding. | In live mode, a Flink Streaming Agent uses a read-only MCP tool to look up the invoice and supplier context. The finding and its source appear beside the ledger. |
| Confirm a successful simulated callback through the vendor master contact. | The ledger checks the verified version and records the final release once. The held exposure falls to S$0. |
| Replay with Straits Precision Components or 1,000 payments. | The second supplier changes the shipment, invoice, and amount. A 1,000-payment batch still generates one exception. |

## Verified Live Runs

Both batches used the deployed Flink agent, a real MCP lookup, and committed Kafka findings. The table reports individual runs on 3 December 2026. Finding time includes the model, Kafka commits, and polling from the dashboard API.

| Batch | Released Before Callback | Held | Simulated Exposure Held | MCP Lookup | Finding Observed |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Meridian, 100 payments](demo/meridian-run.json) | 99 | 1 | S$186,400 | 130 ms | 37.22 s |
| [Straits, 1,000 payments](demo/straits-run.json) | 999 | 1 | S$92,850 | 118 ms | 52.98 s |

Across these two seeded cases, the ledger held **S$279,250 of S$279,250 in unverified payment value** before release. A total of **1,098 unaffected payments** cleared. This measures the two fictional account changes in the demo. Real-world loss prevention would require evaluation against historical payment and fraud outcomes.

For Meridian, a callback confirming the old beneficiary version returned HTTP 409. Confirming the current version released the 100th payment. Repeating that confirmation created zero additional releases or audit events. The records above include the Kafka finding offset and the agent's MCP tool-call receipt.

## How the Decision Works

```mermaid
flowchart LR
    A[Simulated payment batch] --> G{Approved beneficiary version matches?}
    G -->|Yes| R[Release receipt in SQLite]
    G -->|No| H[Hold affected invoice]
    H --> E[Kafka exception topic]
    C[Supplier and invoice context] --> L[Kafka topic with Lightning Table]
    E --> F[Flink AI_RUN_AGENT]
    F -->|MCP queryData| L
    L -->|Matching records| F
    F --> D[Kafka findings topic]
    D --> U[Payment control room]
    H --> U
    U -->|Simulated trusted callback| V{Verified version still current?}
    V -->|Yes| R
    V -->|No| H
```

The ledger makes the release decision in SQLite. The agent handles the part that requires interpretation – matching the words in the supplier notice to a shipment and explaining the mismatch to the operator. Only the exception enters the agent pipeline, so delays in the model or MCP lookup leave that payment on hold while eligible payments proceed. A unique release receipt for each run and invoice prevents duplicate releases.

## Confluent Resources

| Resource | Definition | Purpose |
| --- | --- | --- |
| `btw_invoice_context` | [Context schema](cloud/01-context.sql) | Kafka topic and Lightning Table holding synthetic supplier and invoice evidence. |
| `btw_exceptions` | [Event schema](cloud/02-exceptions.sql) | One review request for the affected supplier, with a run ID and event ID for correlation. |
| `btw_read_context` | [MCP tool](cloud/04-tool.sql) | Exposes the Real-Time Context Engine's read-only `queryData` capability to the agent. |
| `btw_payment_investigator` | [Agent definition](cloud/05-agent.sql) | Uses the workshop model and the MCP tool to investigate the exception. |
| `btw_findings` | [Result schema](cloud/03-findings.sql) and [stream processing query](cloud/06-investigate.sql) | Carries the correlated agent response back to the application. |

The producer and consumer are application clients. The demo uses no managed source or sink connector.

## Business Context

In May 2026, the Singapore Police Force reported at least 66 cases and S$19 million in losses since 1 January involving requests to change vendors’ payment details. Its advisory recommends verifying changes through a separate channel. These figures describe the reported cases in Singapore. The app measures payment counts, elapsed time, and synthetic exposure on each run. [Singapore Police Force advisory](https://www.police.gov.sg/media-hub/news/2026/05/20260520_police_advisory_on_business_email_compromise_scams_involving_requests_to_update_vendors)

## Operating Scope

The local ledger and the single-partition demo topics are sized for a judging session. A production integration would need authenticated operators, independent callback evidence, durable delivery between the ledger and Kafka, a payment-provider idempotency contract, and load testing at the intended throughput. The 1,000-payment replay exercises one agent investigation while the ledger checks 1,000 invoices.

Fresh clones need `git submodule update --init` from the repository root for the cloud workshop. The local rehearsal can run directly from `hackathon/`.

## Reproduce the Checks

Run these commands from `hackathon/`.

```powershell
uv run --locked pytest -q
uv run --locked python -m tests.benchmark
```

The benchmark creates seven fresh batches at each size and times the local SQL release statement. It excludes the transaction commit, model, network, and dashboard. The tests exercise duplicate callbacks, stale versions, simultaneous release attempts, and API behaviour.

## Submission Materials

Use the [public application repository](https://github.com/jiroprudencio/confluent-streamhouse-ai-day/tree/main/hackathon) in the [hackathon submission form](https://docs.google.com/forms/d/e/1FAIpQLSdVnsuIXqNPa0CYhAqQtu7dsNrNRrJ8Q9i3aPfpTX4z4-AhFw/viewform). The app uses **Streaming Agents** and **Lightning Tables**. The MCP connection is a tool connection to Confluent's Real-Time Context Engine.

The commands below copy the technical fields from the deployed SQL. Run each from `hackathon/` before pasting its corresponding field.

```powershell
# Flink stream processing query
Get-Content -Raw cloud/06-investigate.sql | Set-Clipboard

# Table schemas
(Get-Content -Raw cloud/01-context.sql, cloud/02-exceptions.sql, cloud/03-findings.sql, cloud/03-trace.sql) -join "`n" | Set-Clipboard
```

The organisers ask the entrant to write the marked business-impact field and take the Confluent UI screenshot personally. In the workshop cluster, open **Stream Lineage**, select `btw_findings`, and show its upstream `btw_exceptions` stream and the Flink statement. The form also accepts a screenshot of the app in Confluent UI. Share the original screenshot through a public-view link, check the link in a signed-out browser, and enter your own contact and consent details.
