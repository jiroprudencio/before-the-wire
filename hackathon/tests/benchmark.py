"""Replay two local batch sizes and report actual SQLite gate execution times."""

import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from typing import Any

from btw.ledger import Ledger


def measure(ledger: Ledger, count: int, repeats: int = 7) -> dict[str, Any]:
    """Measure a fresh batch per repetition and assert the release invariant.

    Args:
        ledger: Temporary SQLite ledger.
        count: Number of synthetic invoices per batch.
        repeats: Independent batch runs.

    Returns:
        Per-batch release counts and local SQL gate timings in milliseconds.
    """
    timings: list[float] = []
    for _ in range(repeats):
        run: str = ledger.start("meridian", count, "local")
        ledger.change_beneficiary(run)
        ledger.gate(run)
        state: dict[str, Any] = ledger.snapshot(run)
        if (state["released"], state["held"]) != (count - 1, 1):
            raise RuntimeError("Payment count invariant failed.")
        timings.append(state["elapsed_ms"])
    return {
        "invoices": count,
        "runs": repeats,
        "released_before_callback": count - 1,
        "held_before_callback": 1,
        "median_gate_ms": round(median(timings), 3),
        "min_gate_ms": round(min(timings), 3),
        "max_gate_ms": round(max(timings), 3),
    }


def main() -> None:
    """Print measured local ledger timing, excluding cloud investigation and UI pacing."""
    with TemporaryDirectory() as directory:
        ledger: Ledger = Ledger(Path(directory) / "benchmark.sqlite3")
        print(json.dumps([measure(ledger, count) for count in (100, 1000)], indent=2))


if __name__ == "__main__":
    main()
