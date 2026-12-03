# Confluent Cloud Integration

Before the Wire publishes simulated invoice facts to Kafka. Confluent serves those facts through a Lightning Table. An exception starts a Flink Streaming Agent which queries the table through Confluent’s Real-Time Context Engine MCP server. The local ledger keeps the affected payment on hold throughout the investigation.

## Deploy and Verify

From the `hackathon` folder, with a provisioned AWS Agentic Pit Decisions workshop, run the following commands.

```powershell
uv sync --locked
uv run python cloud/deploy.py deploy
uv run python cloud/deploy.py status
uv run python cloud/smoke.py
```

The deployer reads the adjacent workshop’s ignored credential card at `../quickstart-streamhouse/tmp/agentic-pit-decisions-card.env`. To point it at another workshop deployment, set `F1_CREDS` to its card path. A logged-in Confluent CLI creates the MCP connection and enables the Lightning Table. The card supplies Kafka, Schema Registry, Flink, and read-only RTCE credentials. The Python environment uses the locked `confluent-kafka[avro,schema-registry]`, `python-dotenv`, and `requests` dependencies.

The first deploy may need time for the Lightning Table to become active. Retry the smoke check after provisioning completes. It generates a random invoice ID, publishes it to the evidence table, and emits a synthetic notice that omits that ID. Success requires both the agent’s Kafka finding naming the correct invoice and a correlated successful `queryData` tool response containing that run and invoice. On success, the check writes a timestamped local receipt to `.state/cloud-ready.json`. Every live investigation verifies its own fresh tool response.

## Cloud Resources and Schemas

| Resource | Fields or purpose |
| --- | --- |
| `btw_invoice_context` | Kafka-backed Lightning Table. Raw key `run_id/invoice_id`; Avro value contains the run, supplier ID and name, invoice, shipment reference, amount in major units, currency, approved and current beneficiary versions, and callback reference. |
| `btw_exceptions` | Append-only Avro stream with run ID, event ID, supplier ID, and untrusted notice text. |
| `btw_findings` | Append-only Avro stream with run ID, event ID, and raw agent response. |
| `btw_agent_trace` | Flink system log with request ID, event type, iteration, tool payload, and service metrics. |
| `btw-rtce` / `btw_read_context` | Streamable HTTP MCP connection and a tool allowing only `queryData`. |
| `btw_payment_investigator` | Streaming Agent using the workshop’s existing `llm_textgen_model`. |
| `btw-investigate-v1` | Persistent Flink INSERT that passes `run_id/event_id` and the audit table to `AI_RUN_AGENT`. |

The consumer reads committed Kafka records. Two live runs with committed reads took 47.56 and 76.91 seconds end to end. The MCP service reported 64 and 179 ms for their respective lookups. End-to-end time includes Kafka setup, context publication and visibility, inference, and Flink transaction commits.

The numbered SQL files in this folder define the exact schemas and invocation. The simulator sends only exceptional payments to the agent. Each example topic has one partition. The local app captures each result topic’s high watermark before publishing, filters by run and event, and reads actual Schema Registry types. For higher volume, route by supplier, consume all partitions centrally, and persist consumer offsets and an outbox across process restarts. The single-process benchmark measures local gate throughput. A fresh deployment of the Flink INSERT may replay retained exceptions and incur another model invocation.

## Inspect a Tool Call

In the Flink workspace, select the workshop catalog and database. Replace the identifier below with the request ID from a live receipt. Each tool response records the queried rows and service-reported latency in milliseconds. The finding uses the same run and event identifiers.

```sql
SELECT request_id, iteration, `type`, `data`, metrics
FROM btw_agent_trace
WHERE request_id = 'replace-with-run-id/event-id'
  AND `type` IN ('TOOL_CALL_REQUEST', 'TOOL_RESPONSE');
```

Confluent documents the system log schema and the meaning of its events in [Monitor Streaming Agents](https://docs.confluent.io/cloud/current/ai/streaming-agents/monitor-streaming-agents.html).

## Stop and Remove Resources

To stop the hackathon’s persistent model invocation statement, run `uv run python cloud/deploy.py stop`. This also clears the local readiness marker. To restart, run the deployment and smoke commands above.

For complete removal when the demo and judging period end, disable the Lightning Table for `btw_invoice_context` in the Confluent console. In the workshop Flink workspace, run these statements individually after stopping the investigation. Dropping the four managed tables deletes the demo topics and their retained records.

```sql
DROP AGENT IF EXISTS btw_payment_investigator;
DROP TOOL IF EXISTS btw_read_context;
DROP TABLE IF EXISTS btw_agent_trace;
DROP TABLE IF EXISTS btw_findings;
DROP TABLE IF EXISTS btw_exceptions;
DROP TABLE IF EXISTS btw_invoice_context;
```

In the same cloud environment and region, remove the dedicated MCP connection `btw-rtce` through the Flink connections screen. The Kafka cluster, existing model, original F1 tables, and compute pool belong to the workshop and remain shared resources.
