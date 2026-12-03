"""Exercise the dashboard's REST and WebSocket entry points with an isolated ledger."""

from pathlib import Path
from time import monotonic
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app import app


def test_dashboard_contract(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise the same create, watch, and verify path as the operator.

    Args:
        tmp_path: Temporary folder for persisted state.
        monkeypatch: Isolate the application database.
    """
    monkeypatch.setenv("BTW_DATABASE", str(tmp_path / "api.sqlite3"))
    with TestClient(app) as client:
        assert client.get("/api/state").json()["status"] == "idle"
        assert (
            client.post("/api/runs", json={"supplier_id": [], "count": 100}).status_code
            == 422
        )
        created: Any = client.post(
            "/api/runs", json={"supplier_id": "straits", "count": 100, "mode": "local"}
        )
        assert created.status_code == 201
        run: str = created.json()["run_id"]
        assert (
            client.post(f"/api/runs/{run}/verify", json={"version": 2}).status_code
            == 409
        )
        expiry: float = monotonic() + 12
        with client.websocket_connect(f"/ws?run_id={run}") as socket:
            while monotonic() < expiry:
                state: dict[str, Any] = socket.receive_json()
                if state["agent"]["status"] == "complete":
                    break
            assert state["agent"]["status"] == "complete"
            assert state["held"] == 1 and state["invoice"]["id"] == "INV-3071"
        assert (
            client.post(f"/api/runs/{run}/verify", json={"version": 1}).status_code
            == 409
        )
        for _ in range(2):
            verified: Any = client.post(f"/api/runs/{run}/verify", json={"version": 2})
            assert verified.json()["released"] == 100
        assert client.get(f"/api/runs/{run}").json()["status"] == "verified"
        assert client.get("/api/runs/unknown").status_code == 404
