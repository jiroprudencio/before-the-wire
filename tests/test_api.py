"""Exercise the dashboard's REST and WebSocket entry points with an isolated ledger."""

from pathlib import Path
from time import monotonic
from typing import Any

import pytest
from fastapi.testclient import TestClient
from starlette.testclient import WebSocketDenialResponse
from starlette.websockets import WebSocketDisconnect

from app import app


def test_dashboard_contract(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise the same create, watch, and verify path as the operator.

    Args:
        tmp_path: Temporary folder for persisted state.
        monkeypatch: Isolate the application database.
    """
    monkeypatch.setenv("BTW_DATABASE", str(tmp_path / "api.sqlite3"))
    with TestClient(app, base_url="http://localhost") as client:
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
        payments: str = f"/api/runs/{run}/payments"
        assert client.get(payments).json()["total"] == 0
        assert (
            client.post(f"/api/runs/{run}/verify", json={"version": 2}).status_code
            == 409
        )
        expiry: float = monotonic() + 12
        with client.websocket_connect(f"ws://localhost/ws?run_id={run}") as socket:
            while monotonic() < expiry:
                state: dict[str, Any] = socket.receive_json()
                if state["agent"]["status"] == "complete":
                    break
            assert state["agent"]["status"] == "complete"
            assert state["held"] == 1 and state["invoice"]["id"] == "INV-3071"
        first: dict[str, Any] = client.get(payments, params={"limit": 20}).json()
        rest: dict[str, Any] = client.get(
            payments, params={"offset": 20, "limit": 100}
        ).json()
        assert first["total"] == rest["total"] == 99
        assert len(first["items"]) == 20
        rows: list[dict[str, Any]] = first["items"] + rest["items"]
        assert len({row["id"] for row in rows}) == 99
        assert "INV-3071" not in {row["id"] for row in rows}
        assert {
            "id": "INV-2048",
            "supplier_name": "Meridian Marine Supplies",
            "amount": 186400,
        } in rows
        for params in ({"offset": -1}, {"limit": 0}, {"limit": 101}):
            assert client.get(payments, params=params).status_code == 422
        assert (
            client.post(f"/api/runs/{run}/verify", json={"version": 1}).status_code
            == 409
        )
        for _ in range(2):
            verified: Any = client.post(f"/api/runs/{run}/verify", json={"version": 2})
            assert verified.json()["released"] == 100
        assert client.get(f"/api/runs/{run}").json()["status"] == "verified"
        final: dict[str, Any] = client.get(payments, params={"offset": 99}).json()
        assert final["total"] == 100
        assert final["items"] == [
            {
                "id": "INV-3071",
                "supplier_name": "Straits Precision Components",
                "amount": 92850,
            }
        ]
        assert client.get("/api/runs/unknown/payments").status_code == 404
        assert client.get("/api/runs/unknown").status_code == 404


def test_browser_access(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Enforce the local dashboard origin for writes and live ledger updates."""
    monkeypatch.setenv("BTW_DATABASE", str(tmp_path / "browser.sqlite3"))
    with TestClient(app, base_url="http://localhost:8020") as client:
        assert client.get("/", headers={"host": "external.example"}).status_code == 400
        assert client.get("http://[::1]/").status_code == 200
        assert client.get("/").headers["X-Frame-Options"] == "DENY"
        assert client.get("/static/index.html").headers["X-Frame-Options"] == "DENY"
        with pytest.raises(WebSocketDenialResponse) as denied:
            with client.websocket_connect("ws://external.example/ws"):
                pass
        assert denied.value.status_code == 400
        for origin in ["null", "http://localhost:8021", "https://localhost:8020"]:
            headers: dict[str, str] = {"origin": origin}
            assert client.post("/api/runs", json={}, headers=headers).status_code == 403
            with pytest.raises(WebSocketDisconnect) as rejected:
                with client.websocket_connect(
                    "ws://localhost:8020/ws", headers=headers
                ):
                    pass
            assert rejected.value.code == 1008
        allowed: dict[str, str] = {"origin": "http://localhost:8020"}
        # The request reaches the endpoint's normal input validation.
        assert client.post("/api/runs", json={}, headers=allowed).status_code == 422
        with client.websocket_connect("ws://localhost:8020/ws", headers=allowed) as ws:
            assert ws.receive_json()["status"] == "idle"
