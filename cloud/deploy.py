"""Deploy the Before the Wire statements into an existing Confluent Cloud compute pool."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import requests
from dotenv import dotenv_values

SQL_DIR: Path = Path(__file__).resolve().parent
sys.path.insert(0, str(SQL_DIR.parent))

from btw.live_config import card_path

PIPELINE: str = "btw-investigate-v1"


def cli(arguments: list[str]) -> Any:
    """Return structured CLI output without exposing secrets in error messages.

    Args:
        arguments: Arguments for the CLI.

    Returns:
        The CLI's JSON response, or None for an empty response.

    Raises:
        RuntimeError: A required command failed.
    """
    command: str = " ".join(arguments[:3])
    try:
        result: subprocess.CompletedProcess[str] = subprocess.run(
            ["confluent", *arguments, "-o", "json"],
            capture_output=True,
            text=True,
            timeout=90,
        )
    except FileNotFoundError:
        raise RuntimeError(
            "Install the Confluent CLI and sign in with confluent login."
        ) from None
    except subprocess.TimeoutExpired:
        raise RuntimeError(
            f"Confluent CLI timed out during {command}. Check Cloud status and retry."
        ) from None
    if result.returncode:
        raise RuntimeError(
            f"Confluent CLI could not run {command}. Check confluent login, CLI version, "
            "and your permissions in the Confluent environment."
        )
    try:
        return json.loads(result.stdout) if result.stdout.strip() else None
    except ValueError:
        raise RuntimeError(
            f"Confluent CLI returned invalid JSON for {command}."
        ) from None


def read_card(action: str) -> dict[str, str]:
    """Load the Confluent credentials needed for the requested action.

    Args:
        action: Deploy, status, or stop.

    Returns:
        Validated credential card fields, without the F1 prefix.

    Raises:
        RuntimeError: The card cannot be read or lacks a required field.
    """
    path: Path = card_path()
    if not path.is_file():
        raise RuntimeError(
            "Missing Confluent card. Set F1_CREDS to its path or provide .secrets/confluent.env."
        )
    try:
        values: dict[str, str | None] = dotenv_values(path)
    except (OSError, UnicodeError):
        raise RuntimeError(
            "Cannot read the Confluent card. Check F1_CREDS and file permissions."
        ) from None
    card: dict[str, str] = {
        k.removeprefix("F1_"): v
        for k, v in values.items()
        if k.startswith("F1_") and v and v.strip()
    }
    required: set[str] = {
        "ENVIRONMENT_ID",
        "ORGANIZATION_ID",
        "FLINK_REST_ENDPOINT",
        "FLINK_API_KEY",
        "FLINK_API_SECRET",
    }
    if action != "status":
        required.update(("CATALOG", "DATABASE", "COMPUTE_POOL_ID"))
    if action == "deploy":
        required.update(
            (
                "REGION",
                "CLUSTER_ID",
                "RTCE_API_KEY",
                "RTCE_API_SECRET",
                "RTCE_MCP_ENDPOINT",
            )
        )
    missing: list[str] = sorted("F1_" + name for name in required.difference(card))
    if missing:
        raise RuntimeError(
            "Confluent card is missing "
            + ", ".join(missing)
            + ". Check the exported credential card."
        )
    return card


def check_pipeline(statement: dict[str, Any], card: dict[str, str], sql: str) -> None:
    """Require the deployed job to match this project's statement and target.

    Args:
        statement: Flink statement returned by the API.
        card: Validated Confluent credential fields.
        sql: Expected SQL for this pipeline.

    Raises:
        RuntimeError: A different pipeline occupies this name.
    """
    spec: dict[str, Any] = statement.get("spec") or {}
    props: dict[str, str] = spec.get("properties") or {}
    deployed: str = spec.get("statement") or ""
    if not (
        statement.get("name") == PIPELINE
        and spec.get("compute_pool_id") == card["COMPUTE_POOL_ID"]
        and props.get("sql.current-catalog") == card["CATALOG"]
        and props.get("sql.current-database") == card["DATABASE"]
        and deployed.replace("\r\n", "\n").strip().removesuffix(";")
        == sql.strip().removesuffix(";")
    ):
        raise RuntimeError(
            f"{PIPELINE} conflicts with the expected SQL, catalogue, database, or pool. Inspect the existing statement and check F1_CREDS before retrying."
        )


def lightning(card: dict[str, str]) -> None:
    """Enable the invoice Lightning Table and report its provisioning phase.

    Args:
        card: Validated Confluent credential fields.

    Raises:
        RuntimeError: The CLI cannot inspect or enable the Lightning Table.
    """
    topic: str = "btw_invoice_context"
    scope: list[str] = [
        "--environment",
        card["ENVIRONMENT_ID"],
        "--cluster",
        card["CLUSTER_ID"],
    ]
    tables: list[dict[str, Any]] = cli(["rtce", "rtce-topic", "list", *scope]) or []
    table: dict[str, Any]
    if any(row.get("topic_name") == topic for row in tables):
        table = cli(["rtce", "rtce-topic", "describe", topic, *scope])
    else:
        table = cli(
            [
                "rtce",
                "rtce-topic",
                "create",
                "--topic-name",
                topic,
                *scope,
                "--cloud",
                "aws",
                "--region",
                card["REGION"],
                "--description",
                "Synthetic supplier and invoice evidence for Before the Wire.",
            ]
        ) or {"phase": "REQUESTED"}
    phase: str = table.get("phase") or "UNKNOWN"
    print(f"Lightning Table {topic}: {phase}", flush=True)
    if phase in {"FAILED", "DELETING", "DELETED"}:
        raise RuntimeError(
            f"Inspect {topic} in the cluster’s Lightning Tables page before retrying."
        )
    if phase != "ACTIVE":
        print(
            "Wait for the Lightning Table to become ACTIVE in your cluster before running cloud/smoke.py.",
            flush=True,
        )


def run(action: str) -> None:
    """Deploy the SQL or suspend the persistent investigation.

    Args:
        action: Deploy, status, or stop.

    Raises:
        RuntimeError: Authentication, deployment, or validation failed.
    """
    card: dict[str, str] = read_card(action)
    env: str = card["ENVIRONMENT_ID"]
    endpoint: str = card["FLINK_REST_ENDPOINT"].rstrip("/")
    if not endpoint.startswith("https://"):
        raise RuntimeError("The Flink REST endpoint must use HTTPS.")
    environment_url: str = (
        f"{endpoint}/sql/v1/organizations/{card['ORGANIZATION_ID']}/environments/{env}"
    )
    base: str = f"{environment_url}/statements"
    auth: tuple[str, str] = (card["FLINK_API_KEY"], card["FLINK_API_SECRET"])
    pipeline_url: str = f"{base}/{PIPELINE}"
    current: requests.Response = requests.get(pipeline_url, auth=auth, timeout=30)
    if current.status_code != 404:
        current.raise_for_status()
    if action == "status":
        if current.status_code == 404:
            raise RuntimeError(
                f"{PIPELINE} is missing. Deploy the SQL in your Confluent environment."
            )
        phase: str = current.json()["status"]["phase"]
        if phase != "RUNNING":
            raise RuntimeError(
                f"{PIPELINE} is {phase}. Inspect its status in the Flink workspace."
            )
        print(PIPELINE, phase)
        return
    expected: str = (SQL_DIR / "06-investigate.sql").read_text(encoding="utf-8")
    if current.status_code != 404:
        check_pipeline(current.json(), card, expected)
    if action == "stop":
        if current.status_code != 404:
            deleted: requests.Response = requests.delete(
                pipeline_url, auth=auth, timeout=30
            )
            if deleted.status_code != 404:
                deleted.raise_for_status()
        (SQL_DIR.parent / ".state" / "cloud-ready.json").unlink(missing_ok=True)
        print("Investigation statement stopped.")
        return

    terminal: set[str] = {"FAILED", "DEGRADED", "STOPPED", "COMPLETED", "FAILING"}
    if current.status_code != 404 and current.json()["status"]["phase"] in terminal:
        phase = current.json()["status"]["phase"]
        raise RuntimeError(
            f"{PIPELINE} is {phase}. Inspect its history in Flink before stopping and redeploying the matching statement."
        )
    scope: list[str] = [
        "--cloud",
        "aws",
        "--region",
        card["REGION"],
        "--environment",
        env,
    ]
    connections: list[dict[str, Any]] = (
        cli(["flink", "connection", "list", *scope]) or []
    )
    connection: dict[str, Any] | None = next(
        (row for row in connections if row["name"] == "btw-rtce"), None
    )
    if connection is None:
        if not card["RTCE_MCP_ENDPOINT"].startswith("https://"):
            raise RuntimeError("The MCP endpoint must use HTTPS.")
        response: requests.Response = requests.post(
            f"{environment_url}/connections",
            auth=auth,
            json={
                "name": "btw-rtce",
                "spec": {
                    "connection_type": "MCP_SERVER",
                    "endpoint": card["RTCE_MCP_ENDPOINT"],
                    "auth_data": {
                        "kind": "PlaintextProvider",
                        "data": json.dumps(
                            {
                                "AUTH_TYPE": "BASIC",
                                "USERNAME": card["RTCE_API_KEY"],
                                "PASSWORD": card["RTCE_API_SECRET"],
                                "TRANSPORT_TYPE": "STREAMABLE_HTTP",
                            }
                        ),
                    },
                },
            },
            timeout=30,
            allow_redirects=False,
        )
        if not 200 <= response.status_code < 300:
            raise RuntimeError(
                f"Flink could not create the MCP connection (HTTP {response.status_code}). "
                "Check the Flink key's connection permissions and retry."
            )
    elif (
        connection.get("type", "").upper() != "MCP_SERVER"
        or connection.get("endpoint") != card["RTCE_MCP_ENDPOINT"]
    ):
        raise RuntimeError(
            "The btw-rtce connection targets a different MCP server. Check F1_CREDS and inspect the existing connection."
        )
    if current.status_code != 404 and current.json()["status"]["phase"] == "RUNNING":
        lightning(card)
        print(f"Reusing {PIPELINE} RUNNING in the configured environment.", flush=True)
        return

    path: Path
    for path in sorted(SQL_DIR.glob("*.sql")):
        is_pipeline: bool = path.name == "06-investigate.sql"
        name: str = (
            PIPELINE if is_pipeline else f"btw-setup-{path.stem}-{uuid4().hex[:10]}"
        )
        spec: dict[str, Any] = {
            "statement": path.read_text(encoding="utf-8").strip().removesuffix(";"),
            "compute_pool_id": card["COMPUTE_POOL_ID"],
            "properties": {
                "sql.current-catalog": card["CATALOG"],
                "sql.current-database": card["DATABASE"],
            },
        }
        if not is_pipeline or current.status_code == 404:
            posted: requests.Response = requests.post(
                base, auth=auth, json={"name": name, "spec": spec}, timeout=30
            )
            if not (is_pipeline and posted.status_code == 409):
                posted.raise_for_status()
        deadline: float = time.monotonic() + 160
        while True:
            result: requests.Response = requests.get(
                f"{base}/{name}", auth=auth, timeout=30
            )
            result.raise_for_status()
            statement: dict[str, Any] = result.json()
            if is_pipeline:
                check_pipeline(statement, card, expected)
            phase = statement["status"]["phase"]
            if phase == ("RUNNING" if is_pipeline else "COMPLETED"):
                print(path.name, phase, flush=True)
                break
            if phase in terminal or time.monotonic() > deadline:
                raise RuntimeError(
                    f"{name}: {phase}. Inspect the statement details in the Flink workspace."
                )
            time.sleep(2)
        if path.name.startswith("01"):
            lightning(card)


if __name__ == "__main__":
    parser: argparse.ArgumentParser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", nargs="?", choices=["deploy", "status", "stop"], default="deploy"
    )
    try:
        run(parser.parse_args().action)
    except RuntimeError as exc:
        sys.exit(str(exc))
    except requests.RequestException as exc:
        code: int | None = (
            exc.response.status_code if exc.response is not None else None
        )
        sys.exit(
            f"Flink API request failed{f' (HTTP {code})' if code else ''}. "
            "Check the Confluent endpoint, credentials, permissions, and Flink workspace."
        )
