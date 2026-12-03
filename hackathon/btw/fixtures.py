"""Deterministic, fictional accounts payable fixtures for replayable batches."""

from datetime import datetime, timezone
from typing import Any

SUPPLIERS: dict[str, dict[str, Any]] = {
    "meridian": {
        "name": "Meridian Marine Supplies",
        "invoice_id": "INV-2048",
        "shipment_ref": "Tuas dry-dock delivery",
        "amount_minor": 18640000,
        "callback_ref": "Vendor master • Marine accounts desk • 0142",
        "request_text": (
            "Please use our revised beneficiary for the Tuas dry-dock delivery "
            "before today's payment cut-off. The shipment has already cleared."
        ),
    },
    "straits": {
        "name": "Straits Precision Components",
        "invoice_id": "INV-3071",
        "shipment_ref": "Jurong spindle consignment",
        "amount_minor": 9285000,
        "callback_ref": "Vendor master • Precision accounts desk • 0276",
        "request_text": (
            "Could you route today's settlement for the Jurong spindle consignment "
            "to our updated account? Our finance office has moved banks."
        ),
    },
}


def utc_now() -> str:
    """Return an ISO 8601 UTC time for the event ledger."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def supplier_choices() -> list[dict[str, str]]:
    """Return the public supplier choices in stable order."""
    return [{"id": key, "name": value["name"]} for key, value in SUPPLIERS.items()]


def payment_rows(count: int) -> list[tuple[str, str, str, int]]:
    """Build a batch with one invoice for each selectable supplier.

    Args:
        count: Number of invoices, including the two selectable suppliers.

    Returns:
        Invoice ID, supplier ID, shipment reference, and SGD minor units per row.
    """
    rows: list[tuple[str, str, str, int]] = [
        (value["invoice_id"], key, value["shipment_ref"], value["amount_minor"])
        for key, value in SUPPLIERS.items()
    ]
    for number in range(2, count):
        rows.append(
            (
                f"INV-SIM-{number:04d}",
                f"supplier-{number % 19:02d}",
                f"Dispatch {number:04d}",
                (1250 + (number * 137) % 25000) * 100,
            )
        )
    return rows
