"""Send a synthetic exception to the live investigation and read its Kafka finding."""

from __future__ import annotations

import json
import re
import time
from typing import Any
from uuid import uuid4

import requests
from confluent_kafka import Consumer, KafkaError, Message, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from btw.live_config import card_path, deployment_scope, transport_card

CONTEXT: str = "btw_invoice_context"
EXCEPTIONS: str = "btw_exceptions"
FINDINGS: str = "btw_findings"
TRACE: str = "btw_agent_trace"


def _publish(
    producer: Producer,
    registry: SchemaRegistryClient,
    topic: str,
    value: dict[str, Any],
    key: str | None = None,
) -> None:
    """Publish an acknowledged record using its Flink-created Avro schema.

    Args:
        producer: Authenticated Kafka producer.
        registry: Schema Registry client.
        topic: Destination Kafka topic.
        value: Avro record.
        key: Optional raw primary key.

    Raises:
        RuntimeError: The broker did not acknowledge the record.
    """
    schema: Any = registry.get_latest_version(f"{topic}-value").schema
    encode: AvroSerializer = AvroSerializer(
        registry, schema, conf={"auto.register.schemas": False}
    )
    errors: list[str] = []

    def delivered(error: KafkaError | None, _message: Message) -> None:
        """Capture the broker's delivery outcome."""
        if error is not None:
            errors.append(str(error))

    producer.produce(
        topic,
        key=key,
        value=encode(value, SerializationContext(topic, MessageField.VALUE)),
        on_delivery=delivered,
    )
    if producer.flush(12) or errors:
        raise RuntimeError(f"Kafka did not acknowledge {topic}: {errors}")


def _await_context(
    card: dict[str, str], run_id: str, keys: set[str], deadline: float
) -> None:
    """Wait for the live context rows before triggering the streaming agent.

    Args:
        card: Confluent credentials.
        run_id: Isolated replay identifier.
        keys: Invoice IDs expected in the query response.
        deadline: Monotonic clock deadline.

    Raises:
        TimeoutError: The committed rows have not reached Lightning.
    """
    url: str = f"https://sql.{card['REGION']}.aws.confluent.cloud/query/v1alpha1"
    body: dict[str, str] = {
        "catalog_name": card["ENVIRONMENT_ID"],
        "database_name": card["CLUSTER_ID"],
        "query": f"SELECT invoice_id FROM `btw_invoice_context` WHERE run_id = '{run_id}' LIMIT 10",
    }
    while time.monotonic() < deadline:
        result: requests.Response = requests.post(
            url,
            json=body,
            auth=(card["RTCE_API_KEY"], card["RTCE_API_SECRET"]),
            timeout=10,
        )
        if result.ok:
            rows: list[list[Any]] = result.json().get("result", {}).get("data", [])
            if keys.issubset({str(row[0]) for row in rows}):
                return
        elif result.status_code in {401, 403}:
            result.raise_for_status()
        elif result.status_code < 500 and "DP_TABLE_NOT_AVAILABLE" not in result.text:
            raise RuntimeError(
                f"Lightning query rejected: {result.status_code} {result.text[:250]}"
            )
        time.sleep(1)
    raise TimeoutError("Context has not reached the Lightning Table.")


def _finding(raw: str, context: dict[str, Any]) -> dict[str, Any]:
    """Check the invoice identifier and the required elements of the model's advice.

    Args:
        raw: Text emitted by Flink.
        context: Expected invoice and beneficiary versions from the simulation.

    Returns:
        Matched invoice identifier, model summary, and supporting commentary.

    Raises:
        ValueError: The agent failed to identify the invoice.
    """
    # Managed models occasionally wrap valid JSON in prose or a Markdown fence.
    start: int = raw.find("{")
    if start < 0:
        raise ValueError("The agent returned no structured evidence.")
    data: dict[str, Any]
    data, _ = json.JSONDecoder().raw_decode(raw[start:])
    invoice_id: str = str(context["invoice_id"])
    if data.get("invoice_id") != invoice_id or not isinstance(data.get("summary"), str):
        raise ValueError("The agent could not substantiate the selected invoice.")
    evidence: Any = data.get("evidence")
    if (
        not isinstance(evidence, list)
        or not evidence
        or any(not isinstance(item, str) for item in evidence)
    ):
        raise ValueError("The agent returned incomplete evidence.")
    narrative: str = " ".join([data["summary"], *evidence]).casefold()
    for version in (context["approved_version"], context["current_version"]):
        if not re.search(rf"(?<![\d]){int(version)}(?![\d])", narrative):
            raise ValueError("Agent did not identify both beneficiary versions.")
    if not re.search(
        r"call[\s-]?back|(?:call|contact|phone|verif\w*)[^.]{0,60}independent"
        r"|independent\w*[^.]{0,80}(?:call|contact|phone|verif)",
        narrative,
    ):
        raise ValueError("Agent did not establish the callback action.")
    return {"invoice_id": invoice_id, "summary": data["summary"], "evidence": evidence}


def _tool_receipt(
    data: dict[str, Any], run_id: str, context: dict[str, Any]
) -> dict[str, Any] | None:
    """Extract a correlated receipt from an actual successful MCP tool response.

    Args:
        data: Flink system log record.
        run_id: Run to verify.
        context: Expected invoice, supplier, and beneficiary version facts.

    Returns:
        Tool call metadata and the matching invoice fields from the returned row.
    """
    if data["type"] != "TOOL_RESPONSE":
        return None
    tool: dict[str, Any] = json.loads(data["data"])
    if tool.get("toolName") != "queryData" or tool.get("isError"):
        return None
    payload: dict[str, Any] = json.loads(tool["text"])
    if payload.get("status") != "success":
        return None
    rows: dict[str, Any] = payload.get("rows") or {}
    columns: list[str] = [
        c["name"].lower() for c in rows.get("schema", {}).get("columns", [])
    ]
    record: dict[str, Any]
    for record in rows.get("data", []):
        values: dict[str, Any] = dict(zip(columns, record["row"], strict=True))
        matches: bool = values.get("run_id") == run_id and all(
            str(values.get(field)) == str(context[field])
            for field in (
                "invoice_id",
                "supplier_id",
                "approved_version",
                "current_version",
            )
        )
        if matches:
            metrics: dict[str, Any] = json.loads(data.get("metrics") or "{}")
            return {
                "tool": "queryData",
                "tool_call_id": tool.get("id"),
                "latency_ms": metrics.get("latency_ms"),
                "request_id": data["request_id"],
                "matched_invoice": {
                    "invoice_id": values["invoice_id"],
                    "supplier_id": values["supplier_id"],
                    "approved_version": int(values["approved_version"]),
                    "current_version": int(values["current_version"]),
                },
            }
    return None


def investigate(
    context: dict[str, Any], exception: dict[str, Any], timeout: float = 150
) -> dict[str, Any]:
    """Publish run-specific context and wait for the correlated Flink finding.

    Args:
        context: Supplier and invoice facts for the simulated run.
        exception: Changed beneficiary notice, without its invoice identifier.
        timeout: Maximum time in seconds to await the agent and context.

    Returns:
        Agent evidence and summary after correlation with the current exception.

    Raises:
        RuntimeError: Authentication, delivery, context, or model output failed.
        TimeoutError: The cloud did not complete before the deadline.
    """
    run_id: str = str(exception["run_id"])
    event_id: str = str(exception["event_id"])
    if run_id != context["run_id"] or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", run_id):
        raise ValueError("Invalid investigation run identifier.")
    card: dict[str, str] = transport_card(card_path())
    conf: dict[str, Any] = {
        "bootstrap.servers": card["KAFKA_BOOTSTRAP"].split("://")[-1],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": card["KAFKA_API_KEY"],
        "sasl.password": card["KAFKA_API_SECRET"],
        "log_level": 0,
    }
    registry: SchemaRegistryClient = SchemaRegistryClient(
        {
            "url": card["SCHEMA_REGISTRY_URL"],
            "basic.auth.user.info": f"{card['SR_API_KEY']}:{card['SR_API_SECRET']}",
            "timeout": 12,
        }
    )
    producer: Producer = Producer(
        {**conf, "enable.idempotence": True, "delivery.timeout.ms": 10000}
    )
    consumer: Consumer = Consumer(
        {
            **conf,
            "group.id": f"before-the-wire-{uuid4().hex}",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
        }
    )
    deadline: float = time.monotonic() + timeout
    try:
        partitions: list[TopicPartition] = []
        topic: str
        for topic in (FINDINGS, TRACE):
            high: int = consumer.get_watermark_offsets(
                TopicPartition(topic, 0), timeout=12
            )[1]
            partitions.append(TopicPartition(topic, 0, high))
        consumer.assign(partitions)
        candidates: list[dict[str, Any]] = context.get("candidates") or [context]
        invoice_ids: set[str] = set()
        candidate: dict[str, Any]
        for candidate in candidates:
            row: dict[str, Any] = {
                field: str(candidate[field])
                for field in (
                    "supplier_id",
                    "supplier_name",
                    "invoice_id",
                    "shipment_ref",
                    "amount",
                    "currency",
                )
            }
            row.update(
                run_id=run_id,
                key=f"{run_id}/{row['invoice_id']}",
                approved_version=int(candidate["approved_version"]),
                current_version=int(candidate["current_version"]),
                callback_ref=str(
                    candidate.get("callback_ref", "Vendor master callback")
                ),
            )
            invoice_ids.add(row["invoice_id"])
            _publish(producer, registry, CONTEXT, row, row["key"])
        _await_context(card, run_id, invoice_ids, deadline)
        _publish(
            producer,
            registry,
            EXCEPTIONS,
            {
                "run_id": run_id,
                "event_id": event_id,
                "supplier_id": str(exception["supplier_id"]),
                "notice": str(exception["message"]),
            },
        )
        decode: AvroDeserializer = AvroDeserializer(registry)
        finding: dict[str, Any] | None = None
        receipt: dict[str, Any] | None = None
        while time.monotonic() < deadline:
            record: Message | None = consumer.poll(1)
            if record is None:
                continue
            if record.error():
                raise RuntimeError(f"Kafka consumer: {record.error()}")
            topic = record.topic()
            data: dict[str, Any] = decode(
                record.value(), SerializationContext(topic, MessageField.VALUE)
            )
            if topic == TRACE and data.get("request_id") == f"{run_id}/{event_id}":
                receipt = receipt or _tool_receipt(data, run_id, context)
            if topic == FINDINGS and (data.get("run_id"), data.get("event_id")) == (
                run_id,
                event_id,
            ):
                finding = _finding(data.get("agent_response") or "", context)
                finding.update(
                    run_id=run_id,
                    event_id=event_id,
                    source="Confluent Flink Streaming Agent + RTCE MCP",
                    topic=topic,
                    partition=record.partition(),
                    offset=record.offset(),
                )
            if receipt and finding:
                finding.update(
                    mcp_query_confirmed=True,
                    mcp_receipt=receipt,
                    deployment=deployment_scope(card),
                )
                return finding
        raise TimeoutError(
            "The matching agent finding and its MCP query receipt did not both arrive."
        )
    finally:
        consumer.close()
