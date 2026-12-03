# Before the Wire

https://github.com/user-attachments/assets/5118ba1b-65a2-43f5-8ead-aeb662f36d98

The ledger holds a simulated S$186,400 payment while 99 others clear. A Confluent Streaming Agent then matches the supplier’s note to the held invoice. The 25-second recording shows the submitted dashboard and condenses the wait for that investigation. [Download the demo (MP4)](demo/before-the-wire.mp4?raw=true)

Meridian Marine Supplies has a S$186,400 invoice in today’s payment batch. After the invoice is approved, a note asks accounts payable to send the money to a different bank account. It mentions a Tuas dry-dock delivery but gives no invoice number. Which payment should the operator hold, and can the other 99 go out?

In this walkthrough, you will run the batch, trace the note to an invoice, and release the held payment after a simulated callback. All suppliers, payments, and callback outcomes are fictional. The business risk is real. On 20 May 2026, the Singapore Police Force reported at least 66 cases involving requests to change vendors’ payment details since 1 January, with losses of at least S$19 million. [Singapore Police Force advisory](https://www.police.gov.sg/media-hub/news/2026/05/20260520_police_advisory_on_business_email_compromise_scams_involving_requests_to_update_vendors)

## How the Decision Works

The SQLite ledger compares the beneficiary version approved on each invoice with the version in the supplier record. A mismatch holds that payment immediately. In **Live Confluent** mode, the exception starts a Flink Streaming Agent investigation. The agent looks up the shipment through the Real-Time Context Engine’s read-only MCP tool and returns its finding to the operator.

![The SQLite ledger holds the affected payment. A Flink Streaming Agent looks up the invoice in a Lightning Table through MCP and sends its finding to the operator. The ledger rechecks the beneficiary after the callback.](docs/images/before-the-wire.svg)

[View the workflow at full size](docs/images/before-the-wire.svg) · [Download the editable draw.io diagram](docs/images/before-the-wire.drawio)

## Prerequisites

From a fresh terminal, clone the repository and enter the hackathon folder. If you already have a clone, run `cd hackathon` from its root.

```sh
git clone https://github.com/jiroprudencio/confluent-streamhouse-ai-day.git
cd confluent-streamhouse-ai-day/hackathon
```

| Route | What You Need | What You Will See |
| --- | --- | --- |
| Local rehearsal | [Docker Compose](https://docs.docker.com/compose/install/) with Docker running, or [uv](https://docs.astral.sh/uv/getting-started/installation/) for Python | The payment ledger, a locally generated finding, and a simulated callback. |
| Live Confluent | A provisioned workshop and its credential card | The same ledger, a real Streaming Agent finding, and a receipt for the MCP lookup. Follow the [Confluent Cloud walkthrough](cloud/README.md) to deploy and start the live app, then continue at [2. Start a Payment Batch](#2-start-a-payment-batch). |

## 1. Open the Payment Control Room

Choose one of the two local launch methods.

### Run with Docker Compose

```sh
docker compose up --build -d --wait
```

Open the [Docker payment control room](http://127.0.0.1:8021). On a fresh installation, the ledger shows zero payments and **Exception review** shows **No open exception**. If you have used it before, the dashboard opens your latest run.

### Run with Python

```sh
uv sync --locked
uv run --locked uvicorn app:app --host 127.0.0.1 --port 8020
```

Leave the terminal running and open the [Python payment control room](http://127.0.0.1:8020).

## 2. Start a Payment Batch

1. Select **Start batch** to open the setup dialog. Under **Supplier to change**, select **Meridian Marine Supplies**. Set **Batch size** to **100 payments**.
2. Under **Execution**, select **Local rehearsal**, or **Live Confluent** if you have completed the cloud setup.
3. Select **Start batch**. Watch **Released**, **On hold**, and **Simulated exposure on hold**. Once the ledger check finishes, you should see **99 released**, **1 on hold**, and **S$186,400** awaiting verification.

The dashboard URL now identifies this batch. Bookmark it to return to the same invoice, or start another batch in a second tab to compare the two. Expand **99 released payments** to inspect the release receipts, 20 per page. **Event log** shows when the beneficiary changed and when the ledger placed the hold.

## 3. Investigate the Held Payment

1. Read the **Supplier note** under **Payment ledger**. Find the shipment reference, *Tuas dry-dock delivery*.
2. Compare the highlighted invoice with the **Beneficiary record** in **Exception review**. The shipment matches `INV-2048`. Accounts payable approved version 1, and the supplier record now shows an unverified version 2.
3. In rehearsal, expand **Rehearsal evidence**. In a live run, open **Agent commentary** for the model’s explanation, then **MCP receipt** for the invoice and beneficiary versions returned by `queryData`, the lookup time, and the request ID. **Kafka finding** gives the topic, partition, and offset of the recorded finding. [Inspect the tool call in Flink](cloud/README.md#3-inspect-the-tool-call-in-flink)

> [!NOTE]
> The MCP time measures one lookup. The full investigation also waits for context to become available, model inference, and committed Kafka records. If the investigation is unavailable, the invoice stays on hold for the operator.

In a local rehearsal, select **View recorded live lineage** to see the graph captured during a live demo. In a live run, **Stream Lineage** shows which Kafka topics the deployed Flink statement reads and writes. Select **Open in Confluent** to explore recent activity in your cluster. [View the recorded graph](https://drive.google.com/file/d/1nYu55-tuR2cN65I06QnjLIADCwvQiNl3/view) · [Follow the flow in Confluent Cloud](cloud/README.md#4-follow-the-payment-exception-in-stream-lineage)

## 4. Confirm the Callback

Select **Confirm simulated callback**. This represents contacting the supplier through the accounts desk already on file and confirming the new beneficiary version. The ledger checks that version again before issuing a release receipt.

| Meridian Batch | Released | On Hold | Simulated Exposure on Hold |
| --- | ---: | ---: | ---: |
| Before the callback | 99 | 1 | S$186,400 |
| After confirming version 2 | 100 | 0 | S$0 |

In the recorded live run, confirming the old version returned HTTP 409 and kept the payment on hold. Repeating the valid confirmation created zero additional releases or audit events. [Meridian run record](demo/meridian-run.json)

## Optional Challenge – Check a Larger Batch

Start another batch with **Straits Precision Components** and **1,000 payments**. Read the note before looking at the finding. Which invoice is linked to the *Jurong spindle consignment*, and how much money should remain on hold?

Open **Exception review** to check your answer. You should find `INV-3071`, with **S$92,850** on hold and **999** other payments released. This exercises 1,000 ledger checks and one agent investigation.

## Verified Live Runs

Both runs below used the deployed agent and a run-specific MCP receipt on 3 December 2026. The final column measures the elapsed time from starting the batch until the dashboard API returned the finding.

| Run Record | Released Before Callback | Held | Simulated Exposure Held | MCP Lookup | Finding Observed |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Meridian, 100 payments](demo/meridian-run.json) | 99 | 1 | S$186,400 | 130 ms | 37.22 s |
| [Straits, 1,000 payments](demo/straits-run.json) | 999 | 1 | S$92,850 | 118 ms | 52.98 s |

Both affected payments stayed on hold at the release check, covering **S$279,250** in simulated exposure while **1,098 unaffected payments** cleared. Estimating real-world loss prevention would require historical payment and fraud outcomes.

### Reproduce the Checks

An independent clone was tested with fresh Docker volumes in local and live modes. The live run held the S$92,850 Straits invoice, released the other 999 payments, and recorded a 166 ms MCP lookup. [Clean-checkout verification and receipts](demo/judge-verification.json)

With `uv` installed, run the tests and the local benchmark from `hackathon/`.

```sh
uv run --locked pytest -q
uv run --locked python -m tests.benchmark
```

The tests cover stale beneficiary versions, duplicate callbacks, simultaneous release attempts, and API behaviour. The benchmark times the local SQL release statement over seven fresh runs at each batch size. Transaction commits, cloud investigations, and dashboard updates fall outside that timing.

The demo stores the ledger locally and uses single-partition Kafka topics. A production integration would also need authenticated operators, independently recorded callback outcomes, durable delivery from the ledger to Kafka, and a payment provider that can recognise duplicate release requests. [Cloud resources and SQL](cloud/README.md)

## Run Again or Stop

Select **Start batch** to create a new run. Each batch has its own run ID and release receipts.

- **Local Docker rehearsal.** Run `docker compose down` in `hackathon/`. The named volume preserves the ledger for your next session.
- **Python.** Press **Ctrl+C** in the terminal running Uvicorn.
- **Live Confluent.** Stop the app and the separately running Flink statement using the [cloud shutdown instructions](cloud/README.md#run-the-walkthrough-again-or-stop-the-investigation). The live Docker configuration uses its own ledger volume.

## Troubleshooting

| What You See | What to Check |
| --- | --- |
| The dashboard does not open. | Use port **8021** for Docker or **8020** for Python. For Docker, run `docker compose ps` and `docker compose logs -f app` from `hackathon/`. If 8021 is occupied, set `BTW_PORT` in your shell before starting Compose and open that port. |
| A live lookup was expected, but the finding says **Local rehearsal**. | Complete the live smoke check in the environment that serves the dashboard. Refresh the page, choose **Live Confluent**, and start a new batch. |
| One payment is held and the finding has not appeared. | Check **Event log** for the hold. In a live run, the finding can arrive later. If lookup fails, check the Flink statement and the MCP connection using the [cloud walkthrough](cloud/README.md). |

## Hackathon Submission Materials

The app uses Confluent Streaming Agents and Lightning Tables. The producer and consumer connect directly to Kafka, and the agent uses an MCP connection to the Real-Time Context Engine. Use the [public application repository](https://github.com/jiroprudencio/confluent-streamhouse-ai-day/tree/main/hackathon) for the repository field.

To copy the Flink query in PowerShell, run the following command from `hackathon/`.

```powershell
Get-Content -Raw cloud/06-investigate.sql | Set-Clipboard
```

The following command copies the four Flink SQL table definitions. The Avro files in this repository contain the version 1 value schemas retrieved from the live demo’s Schema Registry. [View the four Avro schemas](demo/schemas/) · [Find the subjects in Confluent Cloud](cloud/README.md#inspect-the-four-topic-schemas)

```powershell
(Get-Content -Raw cloud/01-context.sql, cloud/02-exceptions.sql, cloud/03-findings.sql, cloud/03-trace.sql) -join "`n" | Set-Clipboard
```

The organisers ask entrants to write the marked business-impact answer and take their own Confluent UI screenshot. Capture the native graph with `btw_exceptions`, `btw-investigate-v1`, and `btw_findings` visible. Check that your screenshot link opens in a signed-out browser before completing the [submission form](https://docs.google.com/forms/d/e/1FAIpQLSdVnsuIXqNPa0CYhAqQtu7dsNrNRrJ8Q9i3aPfpTX4z4-AhFw/viewform).
