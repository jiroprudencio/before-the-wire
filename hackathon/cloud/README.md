# Before the Wire on Confluent Cloud

Follow one supplier notice from Kafka to a verified invoice match in **your own Confluent Cloud organisation**. You’ll deploy a Flink Streaming Agent, give it read-only access to an invoice Lightning Table through the Model Context Protocol (MCP), and inspect the receipt for its lookup. The invoices, bank changes, and payments are simulated. You can also try the [local rehearsal](../README.md#1-open-the-payment-control-room) and inspect the [recorded live runs](../README.md#verified-live-runs) without cloud credentials.

## Prerequisites

- Install Git, `uv`, Terraform, and the Confluent CLI on the host. Docker Compose is optional for the dashboard. [Workshop installation commands](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md#prerequisites)
- Use an account with permission to create the workshop resources and keys. The pinned deployer expects `OrganizationAdmin` for a new environment, or `EnvironmentAdmin` in a suitable existing one. The workshop uses AWS `us-east-1` and Confluent-hosted Claude. [Workshop credential requirements](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/scripts/credentials.py#L45-L53)
- The workshop asks for a payment method before provisioning. Check your organisation’s credit balance, expiry, and access to hosted model inference before deploying. Trial credit offsets eligible usage, and active resources can accrue charges after that credit ends. [Workshop billing instructions](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md#set-up-confluent-cloud) · [Confluent Cloud free trial](https://docs.confluent.io/cloud/current/get-started/free-trial.html)

### Bootstrap a Fresh Environment

From the root of your clone, initialise the pinned workshop, sign in to your organisation, and deploy **lab 2, Agentic Pit Decisions**. Accept the new-environment option to keep your review deployment separate.

```sh
git submodule update --init -- quickstart-streamhouse
cd quickstart-streamhouse
confluent login
uv run --locked deploy --lab agentic-pit-decisions
cd ../hackathon
uv sync --locked
```

The bootstrap provisions Kafka, Schema Registry, a Flink compute pool, the hosted `llm_textgen_model`, and a private credential card at `quickstart-streamhouse/tmp/agentic-pit-decisions-card.env`. Continue directly to the payment deployment below. The race simulator and Pit Wall are optional workshop exercises. If you already have your own workshop card, start in `hackathon/`, run `uv sync --locked`, and point `F1_CREDS` at its absolute path when it lives outside the default location. Keep the card and your Terraform state local. [Pinned workshop walkthrough](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md#deploy-to-confluent-cloud)

## 1. Deploy the Streaming Agent

Run the deployer on the host. It submits the numbered SQL files to the workshop compute pool and uses the CLI to create the MCP connection and enable the Lightning Table.

```sh
uv run --locked python cloud/deploy.py deploy
uv run --locked python cloud/deploy.py status
```

**Check the result.** The status command should print `btw-investigate-v1 RUNNING`. This continuous statement invokes the agent for each new payment exception. Leave it running while you use the dashboard.

| Deployed Resource | What It Does |
| --- | --- |
| [`btw_invoice_context`](01-context.sql) | Stores supplier, shipment, invoice, amount, beneficiary versions, and callback details. The Lightning Table exposes these records for lookup. Each raw key combines the run and invoice IDs. |
| [`btw_exceptions`](02-exceptions.sql) | Carries the supplier’s notice, supplier ID, run ID, and event ID to Flink. |
| [`btw_read_context`](04-tool.sql) | Gives the agent access to `queryData` through the `btw-rtce` MCP connection. |
| [`btw_payment_investigator`](05-agent.sql) | Uses the workshop model to match the shipment wording to an invoice and explain the beneficiary change. |
| [`btw-investigate-v1`](06-investigate.sql) | Calls `AI_RUN_AGENT`, writes the result to [`btw_findings`](03-findings.sql), and records tool activity in [`btw_agent_trace`](03-trace.sql). |

### Inspect the Four Topic Schemas

In your deployed environment, open **Schema Registry → Schemas** and search for `btw_`. Open each value subject below to inspect its registered Avro fields, version, and schema ID. In **Clusters → your workshop cluster → Topics**, the corresponding topics show messages after a successful smoke check. [Confluent Schema Registry guide](https://docs.confluent.io/cloud/current/sr/schemas-manage.html)

| Value Subject | Fields to Check |
| --- | --- |
| `btw_invoice_context-value` | `invoice_id`, `shipment_ref`, `approved_version`, and `current_version` |
| `btw_exceptions-value` | `run_id`, `event_id`, `supplier_id`, and `notice` |
| `btw_findings-value` | `run_id`, `event_id`, and `agent_response` |
| `btw_agent_trace-value` | `request_id`, `type`, `data`, and `metrics` |

Open **Lightning Tables** in the same cluster and check that `btw_invoice_context` is active. In the Flink workspace, select the workshop catalogue and database. Run each statement in a separate cell to inspect the hosted model, the agent’s configured tool, and the tool’s MCP connection. [Flink DESCRIBE reference](https://docs.confluent.io/cloud/current/flink/reference/statements/describe.html)

```sql
DESCRIBE MODEL llm_textgen_model;
DESCRIBE AGENT btw_payment_investigator;
DESCRIBE TOOL btw_read_context;
```

The model should list provider `confluent`, and the tool should reference `btw-rtce`. The smoke check below exercises the actual lookup.

## 2. Verify a Live Lookup and Open the Dashboard

Choose the same runtime for the smoke check and the dashboard. The check sends a notice about the Orchid crates at Berth Seven. The notice omits the randomly generated invoice ID. To pass, the agent must identify the invoice, and its `queryData` receipt must contain the matching record.

### Docker Compose

On native Linux, run `export BTW_UID=$(id -u)` so the container can read the credential card as its owner. Start the live configuration and run the check inside the container.

```sh
docker compose -f compose.yaml -f compose.live.yaml up --build -d
docker compose -f compose.yaml -f compose.live.yaml exec app python cloud/smoke.py
```

The live configuration mounts the card as a read-only secret and stores the ledger and smoke-check receipt in a dedicated volume. Open the [Docker dashboard](http://127.0.0.1:8021).

### Python

Run the check on the host, then start the dashboard.

```sh
uv run --locked python cloud/smoke.py
uv run --locked uvicorn app:app --host 127.0.0.1 --port 8020
```

Leave the server running and open the [Python dashboard](http://127.0.0.1:8020).

**Check the result.** The smoke check prints JSON with `mcp_query_confirmed` set to `true`, `mcp_receipt.tool` set to `queryData`, and a Kafka finding offset. It writes the receipt to `.state/cloud-ready.json` in the runtime you chose. Refresh the dashboard, select **Live Confluent**, and start a payment batch. Each new investigation produces its own receipt. [Continue the payment walkthrough](../README.md#2-start-a-payment-batch)

## 3. Inspect the Tool Call in Flink

1. Copy `mcp_receipt.request_id` from the smoke-check output.
2. In the Confluent Cloud Flink workspace, select the workshop catalogue and database. Replace the placeholder below with the complete request ID, including the slash, and run the query.

   ```sql
   SELECT request_id, iteration, `type`, `data`, metrics
   FROM btw_agent_trace
   WHERE request_id = 'replace-with-run-id/event-id'
     AND `type` IN ('TOOL_CALL_REQUEST', 'TOOL_RESPONSE');
   ```

3. Find the `TOOL_RESPONSE` for `queryData`. Inspect the returned invoice ID in `data` and the lookup latency in `metrics`, then stop the inspection query. [Confluent Streaming Agent monitoring](https://docs.confluent.io/cloud/current/ai/streaming-agents/monitor-streaming-agents.html)

**Check the timing.** In two recorded smoke checks, the lookups took 64 ms and 179 ms. The corresponding end-to-end checks took 47.56 s and 76.91 s, including Kafka setup, Lightning Table visibility, model inference, and Flink transaction commits. The consumer reads committed Kafka records and matches each finding to its run and event.

## 4. Follow the Payment Exception in Stream Lineage

1. Open **Start batch**, choose **Live Confluent**, and start the simulation. Below the payment ledger, expand **Stream Lineage**. **Deployed Flink SQL** shows the input and output declared by the deployed investigation statement.
2. Select **Open in Confluent**. You can also open the workshop cluster, select **Topics**, open `btw_findings`, and choose **View full lineage**.
3. Select a time range that includes the run, such as **Last 1 hour**. Zoom out until you can follow `btw_exceptions` → `btw-investigate-v1` → `btw_findings`. The arrows show how exceptions reach the investigation and where Flink publishes its findings. The `btw_agent_trace` topic carries the agent’s tool activity.

The native graph shows activity across the cluster during the selected period. For the invoice and lookup behind one finding, use the request ID from step 3. [Confluent Stream Lineage documentation](https://docs.confluent.io/cloud/current/stream-governance/stream-lineage.html)

## Run the Walkthrough Again or Stop the Investigation

Start another batch from the dashboard to generate a fresh notice. The demo topics each use one partition. The consumer starts at each result topic’s current high watermark before publishing and decodes records with Schema Registry. A higher-volume implementation would need partition-aware consumers, durable offsets, and an outbox for exceptions.

When you finish, stop the dashboard. For Python, press **Ctrl+C** in the server terminal. For Docker, run the following from `hackathon/`.

```sh
docker compose -f compose.yaml -f compose.live.yaml down
```

Stop the continuous Flink statement separately from the host.

```sh
uv run --locked python cloud/deploy.py stop
```

This deletes the investigation statement and clears the host’s readiness receipt. To resume, follow steps 1 and 2, including the smoke check in your chosen runtime. A fresh Flink statement can replay retained exceptions and trigger further model calls.

### Remove the Hackathon Resources

> [!WARNING]
> Dropping the four managed tables deletes their Kafka topics and retained records. Use this procedure when you have finished with the demo data.

1. Stop the continuous statement as described above. In Confluent Cloud, disable the Lightning Table for `btw_invoice_context`.
2. In the workshop Flink workspace, run each statement individually.

   ```sql
   DROP AGENT IF EXISTS btw_payment_investigator;
   DROP TOOL IF EXISTS btw_read_context;
   DROP TABLE IF EXISTS btw_agent_trace;
   DROP TABLE IF EXISTS btw_findings;
   DROP TABLE IF EXISTS btw_exceptions;
   DROP TABLE IF EXISTS btw_invoice_context;
   ```

3. In the workshop environment and region, open the Flink connections screen and remove `btw-rtce`. The workshop owns the shared cluster, model, and compute pool.

If you created a dedicated workshop for this review, follow the workshop’s clean-up instructions to remove its billable infrastructure as well. Review Terraform’s target environment before confirming destruction. [Workshop clean-up](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md#run-the-lab-again-or-tear-it-down)

## Troubleshooting

| Symptom | What to Check |
| --- | --- |
| Deployment cannot find the credential card. | Check that the workshop deployment produced its card. If you set `F1_CREDS`, verify that it points to the file in the host shell where you run the deployer. |
| The smoke check times out while waiting for context. | Open **Topics** in the workshop cluster and check that the Lightning Table for `btw_invoice_context` is active. Run the smoke check again after activation. |
| The investigation times out while waiting for a finding or receipt. | Run the status command from step 1. If the statement is running, inspect the Flink trace for that request. A payment with an unverified beneficiary stays on hold while the operator investigates. |
| The dashboard opens in rehearsal after a successful check. | Check the dashboard port, refresh the page, and select **Live Confluent**. For Docker, use the live Compose configuration and run the smoke check inside its `app` container. |
