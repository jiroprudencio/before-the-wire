# Before the Wire

Before the Wire is an accounts payable demo built for the Confluent Streamhouse AI Day hackathon on 3 December 2026. A supplier sends new bank details after an invoice has been approved. The ledger holds the affected payment and releases the rest of the batch.

In live mode, the hold sends an exception to Kafka. A Flink Streaming Agent uses the Model Context Protocol (MCP) to look up the supplier’s shipment in a Lightning Table and identify the invoice. An operator reviews the match and confirms the new details through a simulated callback. Across two live runs, the ledger held **S$279,250 in simulated payments** and released **1,098 unaffected payments**. [Watch the 25-second demo and follow the walkthrough](hackathon/README.md) · [Inspect the run records](hackathon/README.md#verified-live-runs)

## Try the Payment Demo

From the repository root, start the local rehearsal with Docker Compose. It runs without cloud credentials.

```sh
docker compose -f hackathon/compose.yaml up --build -d --wait
```

Open the [payment control room](http://127.0.0.1:8021), select **Start batch**, and choose **Local rehearsal**. To run the agent in your own Confluent Cloud environment, follow the [live deployment guide](hackathon/cloud/README.md).

## Repository Guide

- **[`hackathon/`](hackathon/)** contains the Before the Wire app, its Flink SQL, and the demo evidence. [View the version submitted for judging](https://github.com/jiroprudencio/confluent-streamhouse-ai-day/tree/accc7fcb31a092850c67d3432cadbf990738c2e5/hackathon)
- **`quickstart-streamhouse/`** is Confluent’s pinned workshop submodule. In the **F1 Agentic Pit Decisions** lab at Streamhouse AI Day, a simulator streams tyre temperatures from car #88 at Silverstone, and a Flink Streaming Agent recommends when to pit. Before the Wire reuses the lab’s cloud setup for its live payment investigations. [Confluent’s F1 lab walkthrough](https://github.com/confluentinc/quickstart-streamhouse/blob/65ebf3db35200fda9b4bb12ca64eadd8c06879ae/docs/agentic-pit-decisions/walkthrough.md)
