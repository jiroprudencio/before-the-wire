# Confluent Streamhouse AI Day

This repository contains **Before the Wire**, an accounts payable demo built for the hackathon, and Confluent’s **F1 Agentic Pit Decisions** workshop. Both use streaming data to investigate a decision while there is still time to act.

| Walkthrough | What You Will Do | What You Need |
| --- | --- | --- |
| [Before the Wire](hackathon/README.md) | Hold one supplier payment after a bank account change, inspect the evidence, and clear the remaining payments. | Docker Compose for the credential-free rehearsal, or [your own Confluent Cloud deployment](hackathon/cloud/README.md) for a live agent run. |
| [F1 Agentic Pit Decisions](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md) | Stream a simulated race and inspect the agent’s pit decisions for car #88. | The workshop tools and a Confluent Cloud account for the live lab. |

## Start Before the Wire

1. Clone the repository and enter its root directory.

   ```sh
   git clone https://github.com/jiroprudencio/confluent-streamhouse-ai-day.git
   cd confluent-streamhouse-ai-day
   ```

2. Start the payment control room with Docker running.

   ```sh
   docker compose -f hackathon/compose.yaml up --build -d
   ```

3. Open the [payment control room](http://127.0.0.1:8021). Select **Start batch**, **Meridian Marine Supplies**, **100 payments**, and **Local rehearsal**, then start the batch. The ledger releases **99** payments and holds **S$186,400** on invoice `INV-2048`. Confirm the simulated callback to see **100 released** and **S$0 on hold**. [Payment walkthrough](hackathon/README.md#2-start-a-payment-batch)

## Inspect the Live Evidence

The public run records contain the Streaming Agent’s finding, Kafka offset, MCP tool call ID, and lookup duration for two synthetic batches. Together, they show **S$279,250 held** and **1,098 unaffected payments released** before callback. You can inspect both records directly from GitHub. [Meridian record](hackathon/demo/meridian-run.json) · [Straits record](hackathon/demo/straits-run.json)

To produce a fresh receipt and inspect the four Avro schemas, Lightning Table, and native Stream Lineage graph in your own Confluent Cloud organisation, follow the [independent live deployment walkthrough](hackathon/cloud/README.md).

We also tested the public clone with fresh Docker volumes. The credential-free rehearsal cleared 99 of 100 payments before callback. Using a private credential card for the running workshop, the live container matched a previously unseen invoice in its smoke check, then held the S$92,850 Straits invoice in a separate 1,000-payment batch. The live batch finding appeared after 56.65 seconds, including a 166 ms MCP lookup. [Clean-checkout verification and receipts](hackathon/demo/judge-verification.json)

## Preview the F1 Workshop

From the repository root in PowerShell, initialise the pinned workshop, enter its directory, and launch the Pit Wall with simulated data. Install `uv` first if needed.

```powershell
git submodule update --init -- quickstart-streamhouse
. .\enter-workshop.ps1
uv run --locked f1-pitwall --mock
```

Open the dashboard address printed in the terminal. To connect it to live telemetry, follow the [F1 Agentic Pit Decisions walkthrough](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md). Its deployment creates the cloud resources and credential card used by the race simulator.
