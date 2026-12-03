"""Exercise the model response and real MCP receipt validation."""

import json
from typing import Any

import pytest

from wire_cloud import _finding, _tool_receipt

CONTEXT: dict[str, Any] = {
    "invoice_id": "INV-X",
    "supplier_id": "KITO",
    "approved_version": 3,
    "current_version": 8,
}


@pytest.mark.parametrize(
    "summary",
    [
        "Independently call back the supplier.",
        "Independently verify by calling the supplier on file.",
    ],
)
def test_model_prose_wraps_a_supported_result(summary: str) -> None:
    """Accept a valid result wrapped in prose and reject generic findings."""
    model: dict[str, Any] = {
        "invoice_id": "INV-X",
        "summary": summary,
        "evidence": ["Approved version 3, current version 8."],
    }
    raw: str = f"Result follows.\n```json\n{json.dumps(model)}\n```"
    assert _finding(raw, CONTEXT)["invoice_id"] == "INV-X"
    model["evidence"] = ["Please investigate."]
    with pytest.raises(ValueError, match="versions"):
        _finding(json.dumps(model), CONTEXT)


def test_tool_receipt_matches_the_run_invoice_supplier_and_versions() -> None:
    """Only a successful matching read from queryData can establish a receipt."""
    fields: list[str] = [
        "run_id",
        "invoice_id",
        "supplier_id",
        "approved_version",
        "current_version",
    ]
    rows: dict[str, Any] = {
        "schema": {"columns": [{"name": field} for field in fields]},
        "data": [{"row": ["r", "INV-X", "KITO", "3", "8"]}],
    }
    tool: dict[str, Any] = {
        "toolName": "queryData",
        "id": "synthetic-test",
        "isError": False,
        "text": json.dumps({"status": "success", "rows": rows}),
    }
    trace: dict[str, Any] = {
        "type": "TOOL_RESPONSE",
        "data": json.dumps(tool),
        "request_id": "r/e",
    }
    receipt: dict[str, Any] | None = _tool_receipt(trace, "r", CONTEXT)
    assert receipt is not None and receipt["tool"] == "queryData"
    assert receipt["matched_invoice"] == CONTEXT
    assert _tool_receipt(trace, "other", CONTEXT) is None
    assert _tool_receipt(trace, "r", {**CONTEXT, "current_version": 9}) is None
    tool["isError"] = True
    trace["data"] = json.dumps(tool)
    assert _tool_receipt(trace, "r", CONTEXT) is None
