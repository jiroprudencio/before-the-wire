# Confluent Streamhouse AI Day

This repository contains **Before the Wire**, an accounts payable demo built for the hackathon, and Confluent’s **F1 Agentic Pit Decisions** workshop. Both use streaming data to investigate a decision while there is still time to act.

| Walkthrough | What You Will Do | What You Need |
| --- | --- | --- |
| [Before the Wire](hackathon/README.md) | Hold one supplier payment after a bank account change, inspect the evidence, and clear the remaining payments. | Docker Compose for the local rehearsal. |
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

3. Open the [payment control room](http://127.0.0.1:8021) and follow [2. Start a Payment Batch](hackathon/README.md#2-start-a-payment-batch). Your first rehearsal runs locally with synthetic invoices. To investigate the same case with a real Flink Streaming Agent and Confluent MCP, use the [Confluent Cloud walkthrough](hackathon/cloud/README.md).

## Preview the F1 Workshop

From the repository root in PowerShell, initialise the pinned workshop, enter its directory, and launch the Pit Wall with simulated data. Install `uv` first if needed.

```powershell
git submodule update --init -- quickstart-streamhouse
. .\enter-workshop.ps1
uv run --locked f1-pitwall --mock
```

Open the dashboard address printed in the terminal. To connect it to live telemetry, follow the [F1 Agentic Pit Decisions walkthrough](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md). Its deployment creates the cloud resources and credential card used by the race simulator.
