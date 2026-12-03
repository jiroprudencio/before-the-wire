"""Deploy the Before the Wire statements into the workshop's existing compute pool."""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import requests
from dotenv import dotenv_values

ROOT: Path = Path(__file__).resolve().parents[2]
SQL_DIR: Path = Path(__file__).resolve().parent
CARD: Path = ROOT / "quickstart-streamhouse" / "tmp" / "agentic-pit-decisions-card.env"
PIPELINE: str = "btw-investigate-v1"


def cli(arguments: list[str], required: bool = True) -> bool:
    """Run the Confluent CLI with captured output.

    Args:
        arguments: Arguments for the CLI.
        required: Raise on failure when true.

    Returns:
        Whether the command succeeded.

    Raises:
        RuntimeError: A required command failed.
    """
    binary: str = shutil.which("confluent") or str(ROOT / ".tools/bin/confluent.exe")
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [binary, *arguments], capture_output=True, text=True, timeout=90
    )
    if required and result.returncode:
        detail: str = result.stderr.strip()
        for sensitive in ("--username", "--password"):
            if sensitive in arguments:
                detail = detail.replace(
                    arguments[arguments.index(sensitive) + 1], "***"
                )
        raise RuntimeError(detail)
    return result.returncode == 0


def run(action: str) -> None:
    """Deploy the SQL or suspend the persistent investigation.

    Args:
        action: Deploy, status, or stop.

    Raises:
        RuntimeError: Authentication, deployment, or validation failed.
    """
    values: dict[str, str | None] = dotenv_values(os.environ.get("F1_CREDS") or CARD)
    card: dict[str, str] = {k.removeprefix("F1_"): v for k, v in values.items() if v}
    env: str = card["ENVIRONMENT_ID"]
    region: str = card["REGION"]
    cluster: str = card["CLUSTER_ID"]
    base: str = (
        f"{card['FLINK_REST_ENDPOINT'].rstrip('/')}/sql/v1/organizations/"
        f"{card['ORGANIZATION_ID']}/environments/{env}/statements"
    )
    auth: tuple[str, str] = (card["FLINK_API_KEY"], card["FLINK_API_SECRET"])
    if action == "status":
        result: requests.Response = requests.get(
            f"{base}/{PIPELINE}", auth=auth, timeout=20
        )
        result.raise_for_status()
        print(PIPELINE, result.json()["status"]["phase"])
        return
    if action == "stop":
        result = requests.delete(f"{base}/{PIPELINE}", auth=auth, timeout=30)
        if result.status_code != 404:
            result.raise_for_status()
        (SQL_DIR.parent / ".state" / "cloud-ready.json").unlink(missing_ok=True)
        print("Investigation statement stopped.")
        return
    scope: list[str] = ["--cloud", "aws", "--region", region, "--environment", env]
    if not cli(["flink", "connection", "describe", "btw-rtce", *scope], False):
        cli(
            [
                "flink",
                "connection",
                "create",
                "btw-rtce",
                *scope,
                "--type",
                "mcp_server",
                "--endpoint",
                card["RTCE_MCP_ENDPOINT"],
                "--username",
                card["RTCE_API_KEY"],
                "--password",
                card["RTCE_API_SECRET"],
                "--transport-type",
                "STREAMABLE_HTTP",
            ]
        )
    path: Path
    for path in sorted(SQL_DIR.glob("*.sql")):
        is_pipeline: bool = path.name.startswith("06")
        name: str = (
            PIPELINE if is_pipeline else f"btw-setup-{path.stem}-{int(time.time())}"
        )
        existing: requests.Response = requests.get(
            f"{base}/{name}", auth=auth, timeout=30
        )
        if existing.status_code == 404:
            spec: dict[str, Any] = {
                "statement": path.read_text(encoding="utf-8").strip().rstrip(";"),
                "compute_pool_id": card["COMPUTE_POOL_ID"],
                "properties": {
                    "sql.current-catalog": card["CATALOG"],
                    "sql.current-database": card["DATABASE"],
                },
            }
            result = requests.post(
                base, auth=auth, json={"name": name, "spec": spec}, timeout=30
            )
            if result.status_code >= 400:
                raise RuntimeError(f"{name}: {result.status_code} {result.text[:900]}")
        else:
            existing.raise_for_status()
        deadline: float = time.monotonic() + 160
        while True:
            result = requests.get(f"{base}/{name}", auth=auth, timeout=30)
            result.raise_for_status()
            status: dict[str, Any] = result.json()["status"]
            phase: str = status["phase"]
            if phase == "COMPLETED" or (is_pipeline and phase == "RUNNING"):
                print(path.name, phase, flush=True)
                break
            if (
                phase in {"FAILED", "DEGRADED", "STOPPED"}
                or time.monotonic() > deadline
            ):
                raise RuntimeError(f"{name}: {phase} {status.get('detail', '')}")
            time.sleep(2)
        if path.name.startswith("01"):
            topic_scope: list[str] = [
                "--topic-name",
                "btw_invoice_context",
                "--environment",
                env,
                "--cluster",
                cluster,
            ]
            if not cli(
                [
                    "rtce",
                    "rtce-topic",
                    "describe",
                    "btw_invoice_context",
                    *topic_scope[2:],
                ],
                False,
            ):
                cli(
                    [
                        "rtce",
                        "rtce-topic",
                        "create",
                        *topic_scope,
                        "--cloud",
                        "aws",
                        "--region",
                        region,
                        "--description",
                        "Synthetic supplier and invoice evidence for Before the Wire.",
                    ]
                )
            print("Lightning Table requested for btw_invoice_context.", flush=True)


if __name__ == "__main__":
    parser: argparse.ArgumentParser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", nargs="?", choices=["deploy", "status", "stop"], default="deploy"
    )
    run(parser.parse_args().action)
