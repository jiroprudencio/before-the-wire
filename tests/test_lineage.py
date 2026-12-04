"""Check that the dashboard exposes only verified, deployment-specific lineage."""

import json
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
import requests
from fastapi.testclient import TestClient

from app import app
from btw import lineage


@pytest.mark.parametrize(
    ("case", "expected_status"),
    [
        ("matching", "available"),
        ("changed_sql", "unavailable"),
        ("other_database", "unavailable"),
        ("forbidden", "unavailable"),
        ("absent_card", "unconfigured"),
    ],
)
def test_deployed_lineage(
    case: str,
    expected_status: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expose the checked SQL flow or a console hand-off when checks fail.

    Args:
        case: Deployment state to exercise.
        expected_status: Expected API status.
        tmp_path: Isolated directory for a workshop card and ledger.
        monkeypatch: Test environment and HTTP transport overrides.
    """
    card: Path = tmp_path / "workshop.env"
    monkeypatch.setenv("F1_CREDS", str(card))
    monkeypatch.setenv("BTW_DATABASE", str(tmp_path / "ledger.sqlite3"))
    if case != "absent_card":
        card.write_text(
            "F1_ENVIRONMENT_ID=env-example\nF1_CLUSTER_ID=lkc-example\n"
            "F1_FLINK_REST_ENDPOINT=https://example.invalid\n"
            "F1_ORGANIZATION_ID=example\nF1_FLINK_API_KEY=test-key\n"
            "F1_FLINK_API_SECRET=test-secret\nF1_CATALOG=workshop\nF1_DATABASE=invoices\n",
            encoding="utf-8",
        )
    sql: str = lineage.STATEMENT.read_text(encoding="utf-8")
    payload: dict[str, Any] = {
        "name": lineage.PIPELINE,
        "spec": {
            "statement": sql if case != "changed_sql" else "SELECT 1",
            "properties": {
                "sql.current-catalog": "workshop",
                "sql.current-database": (
                    "other" if case == "other_database" else "invoices"
                ),
            },
        },
        "status": {"phase": "RUNNING"},
    }
    response: requests.Response = requests.Response()
    response.status_code = 403 if case == "forbidden" else 200
    response._content = json.dumps(payload).encode("utf-8")
    get: Mock = Mock(return_value=response)
    monkeypatch.setattr(lineage.requests, "get", get)
    with TestClient(app, base_url="http://localhost") as client:
        view: dict[str, Any] = client.get("/api/lineage").json()
    assert view["status"] == expected_status
    assert "test-secret" not in json.dumps(view)
    if case == "absent_card":
        get.assert_not_called()
        assert view["console_url"] is None
    else:
        assert view["console_url"] == (
            "https://confluent.cloud/environments/env-example/"
            "clusters/lkc-example/stream-lineage/view/topic-btw_findings"
        )
    if case == "matching":
        assert view["source"] == "flink_sql"
        assert [n["name"] for n in view["nodes"]] == [
            "btw_exceptions",
            "btw-investigate-v1",
            "btw_findings",
        ]
        assert view["edges"] == [
            {"source": "btw_exceptions", "target": "btw-investigate-v1"},
            {"source": "btw-investigate-v1", "target": "btw_findings"},
        ]
    else:
        assert view["edges"] == [] and view["nodes"] == [] and view["source"] is None
