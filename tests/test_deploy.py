"""Regression checks for safe deployment into an existing workshop."""

import json
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from cloud import deploy


def test_card_guidance(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Report missing card fields without exposing any credential values.

    Args:
        tmp_path: Isolated directory for a simulated workshop card.
        monkeypatch: Redirect the card location.
    """
    path: Path = tmp_path / "card.env"
    monkeypatch.setenv("F1_CREDS", str(path))
    with pytest.raises(RuntimeError, match="F1_CREDS"):
        deploy.read_card("status")
    path.write_text("F1_FLINK_API_SECRET=secret-example", encoding="utf-8")
    with pytest.raises(RuntimeError) as error:
        deploy.read_card("status")
    assert "F1_FLINK_API_KEY" in str(error.value)
    assert "F1_RTCE" not in str(error.value)
    assert "secret-example" not in str(error.value)


def test_first_deployment(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Exercise the empty workshop path and retain valid Lightning provisioning.

    Args:
        monkeypatch: Isolate the Flink API and CLI from real resources.
        capsys: Read the readiness guidance printed for the operator.
    """
    card: dict[str, str] = {
        key: key.lower()
        for key in (
            "ENVIRONMENT_ID",
            "ORGANIZATION_ID",
            "FLINK_API_KEY",
            "FLINK_API_SECRET",
            "CATALOG",
            "DATABASE",
            "COMPUTE_POOL_ID",
            "CLUSTER_ID",
            "REGION",
            "RTCE_API_KEY",
            "RTCE_API_SECRET",
            "RTCE_MCP_ENDPOINT",
        )
    }
    card["FLINK_REST_ENDPOINT"] = "https://flink.example"
    card["RTCE_MCP_ENDPOINT"] = "https://rtce.example"
    monkeypatch.setattr(deploy, "read_card", lambda _: card)
    created: dict[str, dict[str, Any]] = {}

    connection_requests: list[dict[str, Any]] = []

    def post(url: str, json: dict[str, Any], **kwargs: Any) -> Mock:
        """Store the submitted statement as the Flink API would."""
        if url.endswith("/connections"):
            assert kwargs["allow_redirects"] is False
            connection_requests.append(json)
            return Mock(status_code=201)
        name: str = json["name"]
        created[name] = {
            **json,
            "status": {"phase": "RUNNING" if name == deploy.PIPELINE else "COMPLETED"},
        }
        return Mock(status_code=201)

    def get(url: str, **_kwargs: Any) -> Mock:
        """Read the matching stored statement or an HTTP 404."""
        name: str = url.rsplit("/", 1)[-1]
        result: Mock = Mock(status_code=200 if name in created else 404)
        result.json.return_value = created.get(name)
        return result

    cli: Mock = Mock(side_effect=[[], [], {"phase": "PROVISIONING"}])
    monkeypatch.setattr(deploy, "cli", cli)
    monkeypatch.setattr(deploy.requests, "post", post)
    monkeypatch.setattr(deploy.requests, "get", get)
    deploy.run("deploy")
    assert len(created) == len(list(deploy.SQL_DIR.glob("*.sql")))
    assert (
        created[deploy.PIPELINE]["spec"]["compute_pool_id"] == card["COMPUTE_POOL_ID"]
    )
    assert [call.args[0][:3] for call in cli.call_args_list] == [
        ["flink", "connection", "list"],
        ["rtce", "rtce-topic", "list"],
        ["rtce", "rtce-topic", "create"],
    ]
    assert len(connection_requests) == 1
    connection: dict[str, Any] = connection_requests[0]
    assert connection["name"] == "btw-rtce"
    auth_data: dict[str, str] = connection["spec"]["auth_data"]
    assert auth_data["kind"] == "PlaintextProvider"
    assert json.loads(auth_data["data"]) == {
        "AUTH_TYPE": "BASIC",
        "USERNAME": card["RTCE_API_KEY"],
        "PASSWORD": card["RTCE_API_SECRET"],
        "TRANSPORT_TYPE": "STREAMABLE_HTTP",
    }
    assert card["RTCE_API_SECRET"] not in str(cli.call_args_list)
    assert "Wait for the Lightning Table to become ACTIVE" in capsys.readouterr().out


@pytest.mark.parametrize(
    "case", ["matching", "sql", "catalogue", "database", "pool", "completed"]
)
def test_existing_job(case: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Reuse only a matching running job and never create a duplicate.

    Args:
        case: Change to simulate in the existing deployment.
        monkeypatch: Replace external services with test responses.
    """
    card: dict[str, str] = {
        "ENVIRONMENT_ID": "env-a",
        "ORGANIZATION_ID": "org-a",
        "FLINK_REST_ENDPOINT": "https://flink.example",
        "FLINK_API_SECRET": "x",
        "FLINK_API_KEY": "y",
        "DATABASE": "db",
        "CATALOG": "cat",
        "COMPUTE_POOL_ID": "pool-a",
        "REGION": "us-east-1",
        "RTCE_MCP_ENDPOINT": "https://rtce.example",
    }
    sql: str = (deploy.SQL_DIR / "06-investigate.sql").read_text(encoding="utf-8")
    data: dict[str, Any] = {
        "name": deploy.PIPELINE,
        "status": {"phase": "COMPLETED" if case == "completed" else "RUNNING"},
        "spec": {
            "compute_pool_id": "changed" if case == "pool" else "pool-a",
            "statement": "SELECT 1" if case == "sql" else sql,
            "properties": {
                "sql.current-database": "other" if case == "database" else "db",
                "sql.current-catalog": "other" if case == "catalogue" else "cat",
            },
        },
    }
    response: Mock = Mock(status_code=200)
    response.json.return_value = data
    monkeypatch.setattr(deploy, "read_card", lambda _: card)
    monkeypatch.setattr(deploy.requests, "get", Mock(return_value=response))
    writes: Mock = Mock(side_effect=AssertionError("Unexpected statement mutation"))
    monkeypatch.setattr(deploy.requests, "post", writes)
    monkeypatch.setattr(deploy.requests, "delete", writes)
    cli: Mock = Mock(
        return_value=[
            {
                "name": "btw-rtce",
                "type": "MCP_SERVER",
                "endpoint": card["RTCE_MCP_ENDPOINT"],
            }
        ]
    )
    monkeypatch.setattr(deploy, "cli", cli)
    lightning: Mock = Mock()
    monkeypatch.setattr(deploy, "lightning", lightning)
    if case == "matching":
        deploy.run("deploy")
        lightning.assert_called_once_with(card)
    else:
        with pytest.raises(RuntimeError, match="conflicts|COMPLETED"):
            deploy.run("deploy")
        cli.assert_not_called()
    writes.assert_not_called()


def test_cli_errors_hide_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    """Surface CLI authentication failures without echoing credentials.

    Args:
        monkeypatch: Simulate a CLI failure with sensitive output.
    """
    process: subprocess.CompletedProcess[str] = subprocess.CompletedProcess(
        [], 1, "", "bad secret-example"
    )
    monkeypatch.setattr(deploy.subprocess, "run", Mock(return_value=process))
    with pytest.raises(RuntimeError) as error:
        deploy.cli(["rtce", "rtce-topic", "list"])
    assert "confluent login" in str(error.value)
    assert "secret-example" not in str(error.value)
