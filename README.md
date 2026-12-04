# Before the Wire

A genuine invoice can still be paid into a scammer’s bank account. Between 1 January and 20 May 2026, the Singapore Police Force reported **at least 66 cases and at least S$19 million in losses** involving fraudulent requests to change vendors’ payment details. [Read the police advisory](https://www.police.gov.sg/media-hub/news/2026/05/20260520_police_advisory_on_business_email_compromise_scams_involving_requests_to_update_vendors)

Before the Wire helps accounts payable teams hold an affected payment while the rest of the batch clears. Built for Confluent Streamhouse AI Day, the prototype follows a supplier’s last-minute note about a Tuas dry-dock delivery. The note gives no invoice number.

https://github.com/user-attachments/assets/5118ba1b-65a2-43f5-8ead-aeb662f36d98

The 25-second demo follows one simulated S$186,400 payment through the dashboard. [Download the video](docs/demo.mp4?raw=true) · [View the dashboard still](docs/dashboard.jpg)

## The Payment Decision

The ledger checks the bank-account version approved on each invoice against the current supplier record. A mismatch holds the payment immediately. In live mode, a Confluent Streaming Agent uses the shipment reference to find the invoice and show the operator its evidence. To release the payment, the operator confirms the new account through a simulated call to the supplier’s contact already on file.

In two live Confluent runs with fictional suppliers, the ledger held **two payments totalling S$279,250** and cleared **1,098 unaffected payments**. All transfers and callbacks are simulated.

[![The ledger holds the affected payment while a Confluent Streaming Agent finds the invoice. An operator verifies the new account before release.](docs/workflow.svg)](docs/workflow.svg)

[Editable draw.io source](docs/workflow.drawio)

## Run Locally

**Local rehearsal** uses Python to match the shipment reference in the supplier’s note to a sample invoice. It runs without cloud credentials. **Live Confluent** uses a Flink Streaming Agent to look up the invoice in a Lightning Table. Both modes use the same SQLite ledger to hold and release payments.

With Docker Compose installed, start the dashboard from a fresh clone.

```sh
git clone https://github.com/jiroprudencio/before-the-wire.git
cd before-the-wire
docker compose up --build -d --wait
```

Open the [payment control room](http://127.0.0.1:8021). Choose **Start batch → Meridian Marine Supplies → 100 payments → Local rehearsal**. Expect **99 released** and **one on hold**. Confirm the simulated callback to release the last payment. Stop the dashboard with `docker compose down`.

## Engineering

Python, FastAPI, and WebSockets serve the dashboard. SQLite stores amounts in integer cents and enforces one release receipt per invoice per batch. In live mode, Kafka and Flink carry the exception to a Streaming Agent, which queries a Lightning Table through the Model Context Protocol (MCP). Avro schemas are registered in Confluent Schema Registry.

The [test workflow](https://github.com/jiroprudencio/before-the-wire/actions/workflows/tests.yml) runs on every push. Run the same tests locally with `uv run --locked pytest -q`. They cover changed account details, duplicate callbacks, concurrent release attempts, and the agent’s read-only role. [Confluent setup and results](cloud/README.md)
