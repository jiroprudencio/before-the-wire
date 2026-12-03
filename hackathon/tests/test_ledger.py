"""Regression tests for the payment boundary, replay, and agent failure modes."""

import asyncio
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from app import investigate_run
from btw.ledger import Ledger


@pytest.fixture
def ledger(tmp_path: Path) -> Ledger:
    """Create an isolated, durable payment ledger for each test.

    Args:
        tmp_path: Isolated temporary folder.
    """
    return Ledger(tmp_path / "test.sqlite3")


@pytest.mark.parametrize("supplier", ["meridian", "straits"])
@pytest.mark.parametrize("count", [100, 1000])
def test_gate_and_release(ledger: Ledger, supplier: str, count: int) -> None:
    """Hold only the changed beneficiary and release exactly once after callback.

    Args:
        ledger: Isolated database.
        supplier: Selected test supplier.
        count: Simulated batch size.
    """
    run: str = ledger.start(supplier, count, "local")
    with pytest.raises(ValueError, match="not finished"):
        ledger.verify(run, 2)
    ledger.change_beneficiary(run)
    ledger.change_beneficiary(run)
    ledger.gate(run)
    ledger.gate(run)
    held: dict[str, Any] = ledger.snapshot(run)
    assert (held["released"], held["held"], held["pending"]) == (count - 1, 1, 0)
    assert held["held_amount"] == held["invoice"]["amount"]
    with pytest.raises(ValueError, match="Callback refused"):
        ledger.verify(run, 1)
    with ThreadPoolExecutor(max_workers=6) as executor:
        list(executor.map(lambda _: ledger.verify(run, 2), range(12)))
    final: dict[str, Any] = ledger.snapshot(run)
    assert (final["released"], final["held"], final["held_amount"]) == (count, 0, 0)
    assert final["exposure_amount"] == held["held_amount"]
    assert sum(event["kind"] == "verification" for event in final["events"]) == 1
    with ledger.transaction() as conn:
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE run_id=?", (run,)
            ).fetchone()[0]
            == count
        )


def test_duplicate_run_and_agent(ledger: Ledger) -> None:
    """Check ID isolation, durable state, and invoice-free notices.

    Args:
        ledger: Isolated database.
    """
    first: str = ledger.start("meridian", 100, "local")
    second: str = ledger.start("straits", 1000, "local")
    ledger.change_beneficiary(first)
    ledger.gate(first)
    context: dict[str, Any]
    notice: dict[str, str]
    context, notice = ledger.context(first)
    assert context["invoice_id"] not in str(notice)
    assert len(context["candidates"]) == 2
    asyncio.run(investigate_run(ledger, first))
    assert context["invoice_id"] in ledger.snapshot(first)["agent"]["summary"]
    assert ledger.snapshot(second)["released"] == 0
    assert Ledger(ledger.path).snapshot(first) == ledger.snapshot(first)
    with pytest.raises(LookupError):
        ledger.verify("missing", 2)


@pytest.mark.parametrize("fault", ["timeout", "wrong-id", "bad-evidence", "success"])
def test_advisory_cannot_release(
    ledger: Ledger, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    """Keep the payment held under cloud timeout, malformed output, and success.

    Args:
        ledger: Isolated database.
        monkeypatch: Temporary module overrides.
        fault: Injected agent behaviour.
    """
    run: str = ledger.start("meridian", 100, "live")
    ledger.change_beneficiary(run)
    ledger.gate(run)
    cloud: ModuleType = ModuleType("wire_cloud")

    def respond(context: dict[str, Any], notice: dict[str, str]) -> dict[str, Any]:
        """Return the cloud outcome specified by the test.

        Args:
            context: Invoice candidates at the gate.
            notice: Unstructured change notice.
        """
        if fault == "timeout":
            raise TimeoutError("test timeout")
        return {
            "run_id": run if fault != "wrong-id" else "different",
            "event_id": notice["event_id"],
            "summary": f"Review {context['invoice_id']}.",
            "evidence": (
                ["Model claims approved v2 and current v1."]
                if fault != "bad-evidence"
                else {}
            ),
            "source": "test",
            "topic": "btw_findings",
            "partition": 0,
            "offset": 7,
            "mcp_query_confirmed": True,
            "mcp_receipt": {
                "tool": "queryData",
                "tool_call_id": "example-receipt",
                "latency_ms": 12,
                "request_id": "test",
            },
        }

    cloud.investigate = respond
    monkeypatch.setitem(sys.modules, "wire_cloud", cloud)
    asyncio.run(investigate_run(ledger, run))
    state: dict[str, Any] = ledger.snapshot(run)
    assert state["agent"]["status"] == (
        "complete" if fault == "success" else "unavailable"
    )
    assert state["released"] == 99 and state["held"] == 1
    assert state["agent"]["mcp_query_confirmed"] == (fault == "success")
    if fault == "success":
        assert state["agent"]["mcp_receipt"]["tool_call_id"] == "example-receipt"
        assert state["agent"]["evidence"] == [
            "Model claims approved v2 and current v1."
        ]
        assert state["invoice"]["approved_version"] == 1
        assert state["invoice"]["current_version"] == 2
        assert state["agent"]["kafka_finding"] == {
            "topic": "btw_findings",
            "partition": 0,
            "offset": 7,
        }
        assert "Model claims" not in str(state["agent"]["mcp_receipt"])


def test_old_investigation_notes_remain_readable(ledger: Ledger) -> None:
    """Read an older ledger without treating prose as a tool or broker record.

    Args:
        ledger: Isolated database.
    """
    run: str = ledger.start("meridian", 100, "live")
    notes: list[str] = ["Kafka finding: btw_findings / partition 0 / offset 7"]
    with ledger.transaction(write=True) as conn:
        conn.execute(
            "UPDATE runs SET agent_evidence=?, agent_status='complete' WHERE run_id=?",
            (json.dumps(notes), run),
        )
    agent: dict[str, Any] = ledger.snapshot(run)["agent"]
    assert agent["evidence"] == notes
    assert "kafka_finding" not in agent
    assert agent["mcp_receipt"] is None


def test_no_cross_run_release(ledger: Ledger) -> None:
    """Prove one run's confirmed callback leaves the second run held.

    Args:
        ledger: Isolated database.
    """
    runs: list[str] = [ledger.start("meridian", 100, "local") for _ in range(2)]
    for run in runs:
        ledger.change_beneficiary(run)
        ledger.gate(run)
    ledger.verify(runs[0], 2)
    assert ledger.snapshot(runs[1])["held"] == 1


def test_callback_rechecks_current_beneficiary(ledger: Ledger) -> None:
    """Invalidate an outstanding callback when a second beneficiary change arrives.

    Args:
        ledger: Isolated database.
    """
    run: str = ledger.start("meridian", 100, "local")
    ledger.change_beneficiary(run)
    ledger.gate(run)
    with ledger.transaction(write=True) as conn:
        conn.execute(
            "UPDATE beneficiaries SET current_version=3 WHERE run_id=? AND supplier_id='meridian'",
            (run,),
        )
    with pytest.raises(ValueError, match="version 3"):
        ledger.verify(run, 2)
    assert ledger.snapshot(run)["held"] == 1
    ledger.verify(run, 3)
    assert ledger.snapshot(run)["released"] == 100
