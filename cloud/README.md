# Live Payment Investigations

In live mode, payment holds still happen in SQLite. The Flink Streaming Agent reads the supplier’s note, looks up the invoice in Confluent Cloud, and sends its evidence to the payment operator.

![Payment workflow from the ledger’s beneficiary check through Kafka, Flink, and the agent’s invoice lookup to an operator callback.](../docs/workflow.svg)

[Editable draw.io source](../docs/workflow.drawio) · [Flink investigation query](06-investigate.sql) · [Registered Avro schemas](schemas/)

## Connect to Confluent Cloud

Use Python 3.11 or later, uv, and the Confluent CLI. The deployer expects a Kafka cluster with Schema Registry, a Flink compute pool, a hosted `llm_textgen_model`, and credentials for the Real-Time Context Engine. Confluent’s pinned Agentic Pit Decisions quickstart provisions these in AWS `us-east-1` and generates a credential card. Cloud resources and model calls can incur charges. [Confluent prerequisites and provisioning](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md#deploy-to-confluent-cloud)

Set `F1_CREDS` to the absolute path of the generated `tmp/agentic-pit-decisions-card.env` in your shell, or place the card at the Git-ignored `.secrets/confluent.env` in this project. Deploy from the repository root on the host.

```sh
confluent login
uv run --locked python cloud/deploy.py deploy
uv run --locked python cloud/deploy.py status
```

Wait for `btw-investigate-v1 RUNNING` and for the `btw_invoice_context` Lightning Table to become **Active**. Run the smoke check and dashboard in the same environment.

```sh
uv run --locked python cloud/smoke.py
uv run --locked uvicorn app:app --host 127.0.0.1 --port 8020
```

Open the [local dashboard](http://127.0.0.1:8020) and select **Live Confluent**. A successful smoke check returns `mcp_query_confirmed: true`. In a batch, **MCP receipt** identifies the `queryData` lookup, **Kafka finding** shows its partition and offset, and **Stream Lineage** opens the deployment’s topic graph.

For Docker, use the live Compose override. On native Linux, set `BTW_UID` to your numeric user ID so the container can read the private card. The dashboard listens on [port 8021](http://127.0.0.1:8021).

```sh
docker compose -f compose.yaml -f compose.live.yaml up --build -d --wait
docker compose -f compose.yaml -f compose.live.yaml exec app python cloud/smoke.py
```

## Recorded Results

Two live runs on 3 December 2026 used synthetic invoices. The lookup column times the MCP call. The final column includes the wait for the dashboard API to return the agent’s finding.

| Supplier | Batch | Released before callback | Amount held | MCP lookup | Finding available |
| --- | ---: | ---: | ---: | ---: | ---: |
| Meridian Marine Supplies | 100 | 99 | S$186,400 | 130 ms | 37.22 s |
| Straits Precision Components | 1,000 | 999 | S$92,850 | 118 ms | 52.98 s |

To measure the local SQL release check separately, run `uv run --locked python -m tests.benchmark`. The prototype uses single-partition topics and a simulated callback. A production payment system would need authenticated operators, independently verified callback records, and durable delivery between the ledger, Kafka, and the payment provider.

## Stop the Live Resources

Stop Uvicorn with **Ctrl+C** or run `docker compose -f compose.yaml -f compose.live.yaml down`. Then run `uv run --locked python cloud/deploy.py stop` on the host to stop the continuous Flink statement. This leaves the cluster, tables, and model in place.

If you retain the environment, disable the invoice Lightning Table, drop the app’s agent and tool, then drop its four tables and remove the `btw-rtce` connection when you no longer need their data. Dropping tables deletes their retained records. For a dedicated environment, follow [Confluent’s teardown instructions](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md#run-the-lab-again-or-tear-it-down).
