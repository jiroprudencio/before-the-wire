"""Read the deployed Flink transformation and open its native Stream Lineage view."""

import re
from pathlib import Path
from typing import Any

import requests
from dotenv import dotenv_values

from btw.live_config import card_path
from wire_cloud import EXCEPTIONS, FINDINGS

PIPELINE: str = "btw-investigate-v1"
STATEMENT: Path = Path(__file__).resolve().parents[1] / "cloud" / "06-investigate.sql"


def read_lineage() -> dict[str, Any]:
    """Fetch the declared topic flow for the configured Confluent deployment.

    Returns:
        The native console URL, SQL-backed relationships, and lookup status.
    """
    result: dict[str, Any] = {
        "status": "unconfigured",
        "source": None,
        "message": "Configure a Confluent credential card to explore your deployment’s lineage.",
        "console_url": None,
        "nodes": [],
        "edges": [],
    }
    try:
        card: dict[str, str | None] = dotenv_values(card_path())
    except (OSError, UnicodeError):
        return result
    env: str = card.get("F1_ENVIRONMENT_ID") or ""
    cluster: str = card.get("F1_CLUSTER_ID") or ""
    if not re.fullmatch(r"env-[a-z0-9]+", env) or not re.fullmatch(
        r"lkc-[a-z0-9]+", cluster
    ):
        return result
    result.update(
        status="unavailable",
        console_url=(
            f"https://confluent.cloud/environments/{env}/clusters/{cluster}"
            f"/stream-lineage/view/topic-{FINDINGS}"
        ),
        message="The deployment metadata is unavailable. Open Stream Lineage in Confluent Cloud.",
    )
    endpoint: str = (card.get("F1_FLINK_REST_ENDPOINT") or "").rstrip("/")
    org: str | None = card.get("F1_ORGANIZATION_ID")
    key: str | None = card.get("F1_FLINK_API_KEY")
    secret: str | None = card.get("F1_FLINK_API_SECRET")
    if not endpoint.startswith("https://") or not (org and key and secret):
        return result
    url: str = (
        f"{endpoint}/sql/v1/organizations/{org}/environments/{env}/statements/{PIPELINE}"
    )
    try:
        response: requests.Response = requests.get(
            url, auth=(key, secret), timeout=(3, 6), allow_redirects=False
        )
        response.raise_for_status()
        statement: dict[str, Any] = response.json()
        spec: dict[str, Any] = statement["spec"]
        properties: dict[str, Any] = spec["properties"]
        sql: str = spec["statement"]
        phase: str = statement["status"]["phase"]
        if not isinstance(sql, str) or not isinstance(phase, str):
            return result
        expected: str = STATEMENT.read_text(encoding="utf-8").strip().removesuffix(";")
        if (
            statement["name"] != PIPELINE
            or properties["sql.current-catalog"] != card["F1_CATALOG"]
            or properties["sql.current-database"] != card["F1_DATABASE"]
            or sql.replace("\r\n", "\n").strip().removesuffix(";") != expected
        ):
            result["message"] = (
                "The deployed statement differs from the local SQL. Inspect its current flow in Confluent Cloud."
            )
            return result
    except (requests.RequestException, ValueError, KeyError, TypeError, OSError):
        return result
    result.update(
        status="available",
        source="flink_sql",
        message=f"The deployed Flink SQL declares this flow. Statement status: {phase}.",
        nodes=[
            {"id": EXCEPTIONS, "name": EXCEPTIONS, "type": "Kafka topic"},
            {"id": PIPELINE, "name": PIPELINE, "type": "Flink statement"},
            {"id": FINDINGS, "name": FINDINGS, "type": "Kafka topic"},
        ],
        edges=[
            {"source": EXCEPTIONS, "target": PIPELINE},
            {"source": PIPELINE, "target": FINDINGS},
        ],
    )
    return result
