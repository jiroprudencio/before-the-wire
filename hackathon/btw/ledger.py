"""Own the durable SQLite ledger and all simulated payment release decisions."""

import json
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from time import perf_counter_ns
from typing import Any, Iterator
from uuid import uuid4

from btw.fixtures import SUPPLIERS, payment_rows, supplier_choices, utc_now
from btw.live_config import live_readiness

RELEASE_SQL: str = """
    INSERT INTO receipts (run_id, invoice_id, released_version, released_at)
    SELECT i.run_id, i.invoice_id, b.current_version, ?
      FROM invoices AS i
      JOIN beneficiaries AS b USING (run_id, supplier_id)
     WHERE i.run_id = ? AND i.approved_version = b.current_version
       AND NOT EXISTS (
           SELECT 1 FROM receipts AS r
           WHERE r.run_id = i.run_id AND r.invoice_id = i.invoice_id
       )
"""


class Ledger:
    """Manage atomic beneficiary changes, approvals, releases, and audit events."""

    def __init__(self, path: Path) -> None:
        """Initialise or reopen a local ledger.

        Args:
            path: SQLite ledger path.
        """
        self.path: Path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as conn:
            conn.executescript(
                Path(__file__).with_name("ledger.sql").read_text("utf-8")
            )

    @contextmanager
    def transaction(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        """Open an isolated read or write transaction.

        Args:
            write: Reserve the write lock before reading state for modification.

        Yields:
            The connection for one transaction.
        """
        with closing(sqlite3.connect(self.path, timeout=10)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            with conn:
                conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield conn

    @staticmethod
    def _event(conn: sqlite3.Connection, run: str, kind: str, message: str) -> None:
        """Append an event within its parent transaction.

        Args:
            conn: Active transaction.
            run: Batch identifier.
            kind: Event category.
            message: Human-readable ledger event.
        """
        conn.execute(
            "INSERT INTO events(run_id,time,kind,message) VALUES(?,?,?,?)",
            (run, utc_now(), kind, message),
        )

    def start(self, supplier: str, count: int, mode: str) -> str:
        """Create a complete, approved batch with fictional suppliers.

        Args:
            supplier: Supplier whose beneficiary changes during this run.
            count: Batch size of 100 or 1,000 payments.
            mode: Local rehearsal or live agent connection.

        Returns:
            A new run identifier.

        Raises:
            ValueError: A fixture option is invalid.
        """
        if (
            supplier not in SUPPLIERS
            or count not in (100, 1000)
            or mode not in ("local", "live")
        ):
            raise ValueError(
                "Choose a listed supplier, batch size, and operating mode."
            )
        run: str = uuid4().hex
        rows: list[tuple[str, str, str, int]] = payment_rows(count)
        with self.transaction(write=True) as conn:
            conn.execute(
                "INSERT INTO runs(run_id,supplier_id,total,mode,created_at) VALUES(?,?,?,?,?)",
                (run, supplier, count, mode, utc_now()),
            )
            conn.executemany(
                "INSERT INTO beneficiaries VALUES(?,?,1)",
                [
                    (run, supplier_id)
                    for supplier_id in sorted({row[1] for row in rows})
                ],
            )
            conn.executemany(
                "INSERT INTO invoices VALUES(?,?,?,?,?,1)",
                [(run, *row) for row in rows],
            )
            self._event(
                conn,
                run,
                "batch",
                f"{count:,} simulated payments approved against beneficiary version 1.",
            )
        return run

    def change_beneficiary(self, run: str) -> None:
        """Apply the selected supplier change once, before the payment gate.

        Args:
            run: Batch identifier.
        """
        with self.transaction(write=True) as conn:
            row: sqlite3.Row | None = conn.execute(
                "SELECT supplier_id FROM runs WHERE run_id=? AND phase='seeded'", (run,)
            ).fetchone()
            if row is None:
                return
            conn.execute(
                "UPDATE beneficiaries SET current_version=2 WHERE run_id=? AND supplier_id=?",
                (run, row["supplier_id"]),
            )
            conn.execute("UPDATE runs SET phase='changed' WHERE run_id=?", (run,))
            self._event(
                conn,
                run,
                "change",
                f"{SUPPLIERS[row['supplier_id']]['name']} requested a new beneficiary. Version 2 is unverified.",
            )

    def gate(self, run: str) -> None:
        """Release each matching payment and flag the unresolved invoice atomically.

        Args:
            run: Batch identifier.
        """
        with self.transaction(write=True) as conn:
            row: sqlite3.Row | None = conn.execute(
                "SELECT total,supplier_id FROM runs WHERE run_id=? AND phase='changed'",
                (run,),
            ).fetchone()
            if row is None:
                return
            started: int = perf_counter_ns()
            released: int = conn.execute(RELEASE_SQL, (utc_now(), run)).rowcount
            elapsed: float = max((perf_counter_ns() - started) / 1_000_000, 0.001)
            held: int = row["total"] - released
            conn.execute(
                "UPDATE runs SET phase='held',elapsed_ms=?,agent_status='pending' WHERE run_id=?",
                (elapsed, run),
            )
            self._event(
                conn,
                run,
                "release",
                f"{released:,} unchanged payments released in the simulated ledger.",
            )
            self._event(
                conn,
                run,
                "hold",
                f"{held} payment held. Approved beneficiary v1 differs from current v2.",
            )
            self._event(
                conn, run, "agent", "Investigation opened for the remittance notice."
            )

    def verify(self, run: str, version: int) -> None:
        """Apply a simulated trusted callback and recheck the current version.

        Args:
            run: Batch identifier.
            version: Exact beneficiary version confirmed by the fictional contact.

        Raises:
            LookupError: The batch does not exist.
            ValueError: The callback is early or confirms a stale version.
        """
        with self.transaction(write=True) as conn:
            row: sqlite3.Row | None = conn.execute(
                """SELECT r.phase,i.invoice_id,b.current_version
                   FROM runs r JOIN beneficiaries b USING (run_id,supplier_id)
                   JOIN invoices i USING (run_id,supplier_id) WHERE r.run_id=?""",
                (run,),
            ).fetchone()
            if row is None:
                raise LookupError("Run not found.")
            if row["phase"] not in ("held", "verified"):
                raise ValueError("The payment gate has not finished.")
            if version != row["current_version"]:
                raise ValueError(
                    f"Callback refused. Confirm current beneficiary version {row['current_version']}."
                )
            if row["phase"] == "verified":
                return
            conn.execute(
                "UPDATE invoices SET approved_version=? WHERE run_id=? AND invoice_id=?",
                (version, run, row["invoice_id"]),
            )
            released: int = conn.execute(RELEASE_SQL, (utc_now(), run)).rowcount
            if released != 1:
                raise RuntimeError(
                    "Unexpected receipt count. Callback transaction rolled back."
                )
            conn.execute("UPDATE runs SET phase='verified' WHERE run_id=?", (run,))
            self._event(
                conn,
                run,
                "verification",
                f"Independent callback simulated using the stored vendor master contact. Version {version} confirmed.",
            )
            self._event(
                conn,
                run,
                "release",
                f"{row['invoice_id']} released once to verified beneficiary v{version}.",
            )

    def review(
        self,
        run: str,
        status: str,
        summary: str,
        evidence: list[str],
        source: str,
        mcp_receipt: dict[str, Any] | None = None,
        kafka_finding: dict[str, Any] | None = None,
    ) -> None:
        """Persist advisory evidence without any payment authority.

        Args:
            run: Batch identifier.
            status: Completed or unavailable agent status.
            summary: Advisory narrative.
            evidence: Agent commentary or locally generated rehearsal details.
            source: Origin of the result.
            mcp_receipt: Independently consumed, run-correlated tool response metadata.
            kafka_finding: Topic, partition, and offset of the consumed Kafka finding.
        """
        details: str = json.dumps({"notes": evidence, "kafka_finding": kafka_finding})
        with self.transaction(write=True) as conn:
            changed: int = conn.execute(
                """UPDATE runs SET agent_status=?,agent_summary=?,agent_evidence=?,agent_source=?
                   WHERE run_id=? AND agent_status='pending'""",
                (status, summary, details, source, run),
            ).rowcount
            if changed:
                if mcp_receipt:
                    conn.execute(
                        "INSERT INTO mcp_receipts(run_id,receipt) VALUES(?,?)",
                        (run, json.dumps(mcp_receipt)),
                    )
                self._event(conn, run, "agent", f"{source}: {summary}")

    def context(self, run: str) -> tuple[dict[str, Any], dict[str, str]]:
        """Build real ledger context for the payment review and a separate notice.

        Args:
            run: Batch identifier.

        Returns:
            Invoice context including alternative candidates, and a notice without an invoice ID.

        Raises:
            LookupError: The batch does not exist.
        """
        state: dict[str, Any] = self.snapshot(run)
        supplier: str = state["supplier_id"]
        if not supplier:
            raise LookupError("Run not found.")
        candidates: list[dict[str, Any]] = []
        with self.transaction() as conn:
            for row in conn.execute(
                """SELECT i.*,b.current_version FROM invoices i JOIN beneficiaries b
                   USING(run_id,supplier_id) WHERE run_id=? AND supplier_id IN (?,?)""",
                (run, *SUPPLIERS.keys()),
            ):
                fixture: dict[str, Any] = SUPPLIERS[row["supplier_id"]]
                candidates.append(
                    {
                        **dict(row),
                        "amount": row["amount_minor"] / 100,
                        "currency": "SGD",
                        "supplier_name": fixture["name"],
                        "callback_ref": fixture["callback_ref"],
                        # Preserve the comparison at the time the gate raised this case.
                        "approved_version": 1,
                    }
                )
        context: dict[str, Any] = next(
            item.copy() for item in candidates if item["supplier_id"] == supplier
        )
        context["candidates"] = candidates
        notice: dict[str, str] = {
            "run_id": run,
            "supplier_id": supplier,
            "event_id": f"CHANGE-{run}",
            "message": SUPPLIERS[supplier]["request_text"],
        }
        return context, notice

    def unfinished(self) -> list[tuple[str, str, str]]:
        """Return recoverable runs and any in-flight investigation after restart."""
        with self.transaction() as conn:
            return [
                (row["run_id"], row["phase"], row["agent_status"])
                for row in conn.execute(
                    "SELECT run_id,phase,agent_status FROM runs WHERE phase IN ('seeded','changed') OR agent_status='pending'"
                )
            ]

    def released_payments(self, run: str, offset: int, limit: int) -> dict[str, Any]:
        """Read a page of release receipts together with the matching invoices.

        Args:
            run: Batch identifier.
            offset: Number of earlier releases to skip.
            limit: Maximum number of invoices to return.

        Returns:
            The release count and page from the same ledger transaction.

        Raises:
            LookupError: The batch does not exist.
        """
        with self.transaction() as conn:
            if not conn.execute("SELECT 1 FROM runs WHERE run_id=?", (run,)).fetchone():
                raise LookupError("Run not found.")
            total: int = conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE run_id=?", (run,)
            ).fetchone()[0]
            rows: list[sqlite3.Row] = conn.execute(
                """SELECT i.invoice_id, i.supplier_id, i.amount_minor
                   FROM receipts r JOIN invoices i USING (run_id, invoice_id)
                   WHERE r.run_id=?
                   ORDER BY r.released_at, r.invoice_id LIMIT ? OFFSET ?""",
                (run, limit, min(offset, total)),
            ).fetchall()
        items: list[dict[str, Any]] = []
        for row in rows:
            supplier: str = row["supplier_id"]
            name: str = SUPPLIERS.get(supplier, {}).get(
                "name", supplier.replace("-", " ").capitalize()
            )
            items.append(
                {
                    "id": row["invoice_id"],
                    "supplier_name": name,
                    "amount": row["amount_minor"] / 100,
                }
            )
        return {"items": items, "total": total, "offset": offset, "limit": limit}

    def snapshot(self, run: str | None = None) -> dict[str, Any]:
        """Return one internally consistent presentation of a run or the idle state.

        Args:
            run: Specific run identifier, or the most recently created run.

        Returns:
            The dashboard snapshot.

        Raises:
            LookupError: A requested run does not exist.
        """
        configured: bool
        smoke_confirmed: bool
        configured, smoke_confirmed = live_readiness()
        state: dict[str, Any] = {
            "live_available": configured,
            "mcp_query_confirmed": smoke_confirmed,
            "run_id": None,
            "mode": "local",
            "status": "idle",
            "suppliers": supplier_choices(),
            "supplier_id": None,
            "supplier_name": "",
            "total": 0,
            "released": 0,
            "held": 0,
            "pending": 0,
            "released_amount": 0.0,
            "held_amount": 0.0,
            "exposure_amount": 0.0,
            "elapsed_ms": None,
            "agent": {
                "status": "idle",
                "summary": "",
                "evidence": [],
                "source": "",
                "mcp_query_confirmed": False,
                "mcp_receipt": None,
                "case_id": "",
            },
            "invoice": None,
            "events": [],
        }
        with self.transaction() as conn:
            row: sqlite3.Row | None
            if run is None:
                row = conn.execute(
                    "SELECT * FROM runs ORDER BY rowid DESC LIMIT 1"
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT * FROM runs WHERE run_id=?", (run,)
                ).fetchone()
            if row is None:
                if run:
                    raise LookupError("Run not found.")
                return state
            run = row["run_id"]
            supplier: str = row["supplier_id"]
            fixture: dict[str, Any] = SUPPLIERS[supplier]
            case: sqlite3.Row = conn.execute(
                """SELECT i.*,b.current_version FROM invoices i JOIN beneficiaries b
                   USING(run_id,supplier_id) WHERE i.run_id=? AND supplier_id=?""",
                (run, supplier),
            ).fetchone()
            totals: sqlite3.Row = conn.execute(
                """SELECT COUNT(*) AS count,COALESCE(SUM(i.amount_minor),0) AS amount
                   FROM receipts r JOIN invoices i USING(run_id,invoice_id) WHERE r.run_id=?""",
                (run,),
            ).fetchone()
            receipt: sqlite3.Row | None = conn.execute(
                "SELECT receipt FROM mcp_receipts WHERE run_id=?", (run,)
            ).fetchone()
            phase: str = row["phase"]
            # Older runs stored commentary and transport details together in a list.
            details: dict[str, Any] | list[str] = json.loads(row["agent_evidence"])
            held: int = row["total"] - totals["count"] if phase == "held" else 0
            status: str = phase if phase in ("held", "verified") else "processing"
            events: list[dict[str, str]] = [
                dict(event)
                for event in conn.execute(
                    "SELECT time,kind,message FROM events WHERE run_id=? ORDER BY sequence",
                    (run,),
                )
            ]
            state.update(
                run_id=run,
                mode=row["mode"],
                status=status,
                supplier_id=supplier,
                supplier_name=fixture["name"],
                total=row["total"],
                released=totals["count"],
                released_amount=totals["amount"] / 100,
                held=held,
                pending=row["total"] - totals["count"] - held,
                elapsed_ms=row["elapsed_ms"],
                held_amount=case["amount_minor"] / 100 if held else 0.0,
                exposure_amount=(
                    case["amount_minor"] / 100 if phase in ("held", "verified") else 0.0
                ),
                agent={
                    "status": row["agent_status"],
                    "summary": row["agent_summary"],
                    "evidence": (
                        details["notes"] if isinstance(details, dict) else details
                    ),
                    "source": row["agent_source"],
                    "mcp_query_confirmed": receipt is not None,
                    "mcp_receipt": json.loads(receipt["receipt"]) if receipt else None,
                    "case_id": f"CHANGE-{run}",
                },
                invoice={
                    "id": case["invoice_id"],
                    "amount": case["amount_minor"] / 100,
                    "currency": "SGD",
                    "shipment_ref": case["shipment_ref"],
                    "approved_version": case["approved_version"],
                    "current_version": case["current_version"],
                    "callback_ref": fixture["callback_ref"],
                    "request_text": (
                        fixture["request_text"] if phase != "seeded" else ""
                    ),
                },
                events=events,
            )
            if isinstance(details, dict):
                state["agent"]["kafka_finding"] = details.get("kafka_finding")
        return state
