"""Exercise local rehearsal and live eligibility against isolated workshop cards."""

import json
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

import app as dashboard
from btw import live_config


def test_readiness_and_live_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Accept complete local transport configuration and scope historical receipts.

    Args:
        tmp_path: Private directory for the ledger, fake card, and fake receipt.
        monkeypatch: Replace paths and prevent the queued run from calling Confluent.
    """
    card: Path = tmp_path / "workshop.env"
    marker: Path = tmp_path / "cloud-ready.json"
    monkeypatch.setenv("F1_CREDS", str(card))
    monkeypatch.setenv("BTW_DATABASE", str(tmp_path / "ledger.sqlite3"))
    monkeypatch.setattr(live_config, "SMOKE_MARKER", marker)
    queued: Mock = Mock()
    monkeypatch.setattr(dashboard, "schedule", queued)
    body: dict[str, Any] = {"mode": "live", "count": 100, "supplier_id": "meridian"}
    receipt: dict[str, Any] = {"live_available": True, "mcp_query_confirmed": True}
    marker.write_text(json.dumps(receipt), encoding="utf-8")
    read_card: Mock = Mock(wraps=live_config.transport_card)
    monkeypatch.setattr(live_config, "transport_card", read_card)

    with TestClient(dashboard.app, base_url="http://localhost") as client:
        assert live_config.live_readiness() == (False, False)
        refused = client.post("/api/runs", json=body)
        assert refused.status_code == 503 and "F1_CREDS" in refused.json()["detail"]
        card.write_text("F1_CLUSTER_ID=test-cluster", encoding="utf-8")
        assert client.get("/api/state").json()["live_available"] is False
        assert client.post("/api/runs", json=body).status_code == 503
        assert client.get("/api/state").json()["run_id"] is None
        queued.assert_not_called()
        assert read_card.call_count == 1

        fields: dict[str, str] = {
            field: "sample" for field in live_config.REQUIRED_FIELDS
        }
        card.write_text(
            "\n".join(f"F1_{k}={v}" for k, v in fields.items()), encoding="utf-8"
        )
        assert live_config.live_readiness() == (True, False)
        assert client.post("/api/runs", json=body).status_code == 201
        queued.assert_called_once()
        receipt["deployment"] = live_config.deployment_scope(fields)
        marker.write_text(json.dumps(receipt), encoding="utf-8")
        assert live_config.live_readiness() == (True, True)
        assert client.get("/api/state").json()["mcp_query_confirmed"] is True
        assert read_card.call_count == 2

        fields["CLUSTER_ID"] = "another-test-cluster"
        card.write_text(
            "\n".join(f"F1_{k}={v}" for k, v in fields.items()), encoding="utf-8"
        )
        assert live_config.live_readiness() == (True, False)
        marker.write_text("invalid", encoding="utf-8")
        assert live_config.live_readiness() == (True, False)
