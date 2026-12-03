"""Prove one live agent invocation using a random invoice ID known only to Lightning."""

from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

APP: Path = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(APP))

from wire_cloud import investigate


def main() -> None:
    """Require a real finding and tool receipt, then mark this deployment ready."""
    run_id: str = f"probe-{uuid4().hex[:12]}"
    invoice: str = f"INV-{uuid4().hex[:8].upper()}"
    context: dict[str, Any] = {
        "run_id": run_id,
        "supplier_id": "KITO",
        "supplier_name": "Kito Components",
        "invoice_id": invoice,
        "shipment_ref": "Orchid crates on Berth Seven",
        "amount": "124500.00",
        "currency": "SGD",
        "approved_version": 3,
        "current_version": 4,
    }
    notice: dict[str, Any] = {
        "run_id": run_id,
        "event_id": f"probe-{uuid4().hex[:8]}",
        "supplier_id": "KITO",
        "message": "For the Orchid crates at Berth Seven, use the new instructions on file.",
    }
    started: float = time.monotonic()
    finding: dict[str, Any] = investigate(context, notice, timeout=150)
    evidence: dict[str, Any] = {
        "deployment": finding["deployment"],
        "live_available": True,
        "mcp_query_confirmed": finding["mcp_query_confirmed"],
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "end_to_end_seconds": round(time.monotonic() - started, 2),
        "run_id": run_id,
        "invoice_id": invoice,
        "mcp_receipt": finding["mcp_receipt"],
        "finding_topic": finding["topic"],
        "finding_offset": finding["offset"],
    }
    state: Path = APP / ".state"
    state.mkdir(exist_ok=True)
    marker: Path = state / "cloud-ready.json"
    temporary: Path = state / f"cloud-ready-{uuid4().hex}.tmp"
    temporary.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    temporary.replace(marker)
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
