"""Serve the Before the Wire simulation, a durable ledger, and live review updates."""

import asyncio
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.trustedhost import TrustedHostMiddleware

from btw.browser_access import BrowserOriginMiddleware
from btw.ledger import Ledger
from btw.live_config import SETUP_HELP, live_readiness

ROOT: Path = Path(__file__).resolve().parent
LOG: logging.Logger = logging.getLogger("uvicorn.error")
TASKS: set[asyncio.Task[None]] = set()


async def investigate_run(ledger: Ledger, run: str) -> None:
    """Read case evidence and record the advisory response for one exception.

    Args:
        ledger: Durable payment and evidence ledger.
        run: Batch identifier.
    """
    state: dict[str, Any] = ledger.snapshot(run)
    context: dict[str, Any]
    notice: dict[str, str]
    context, notice = ledger.context(run)
    source: str = "Local rehearsal"
    try:
        if state["mode"] == "live":
            source = "Confluent Cloud"
            from wire_cloud import investigate

            result: dict[str, Any] = await asyncio.to_thread(
                investigate, context, notice
            )
            if (
                result.get("run_id") != run
                or result.get("event_id") != notice["event_id"]
                or not isinstance(result.get("summary"), str)
                or not result["summary"].strip()
                or not isinstance(result.get("evidence"), list)
                or not all(isinstance(value, str) for value in result["evidence"])
            ):
                raise ValueError("Unmatched or invalid cloud response.")
            broker_fields: tuple[str, ...] = ("topic", "partition", "offset")
            kafka_finding: dict[str, Any] | None = (
                {field: result[field] for field in broker_fields}
                if all(field in result for field in broker_fields)
                else None
            )
            receipt: dict[str, Any] | None = (
                result.get("mcp_receipt")
                if result.get("mcp_query_confirmed") is True
                and isinstance(result.get("mcp_receipt"), dict)
                else None
            )
            ledger.review(
                run,
                "complete",
                result["summary"],
                result["evidence"],
                result["source"],
                receipt,
                kafka_finding,
            )
        else:
            await asyncio.sleep(0.8)
            matches: list[dict[str, Any]] = [
                row
                for row in context["candidates"]
                if row["shipment_ref"].casefold() in notice["message"].casefold()
            ]
            if len(matches) != 1:
                raise ValueError("The rehearsal notice has no unique shipment match.")
            invoice: dict[str, Any] = matches[0]
            summary: str = (
                f"The notice refers to {invoice['shipment_ref']}, matching {invoice['invoice_id']}. "
                f"The payment was approved for beneficiary v{invoice['approved_version']}, "
                f"but the vendor master now shows v{invoice['current_version']}. "
                "Keep the payment on hold and call the contact on file."
            )
            ledger.review(
                run,
                "complete",
                summary,
                [
                    f"Shipment match: {invoice['shipment_ref']}",
                    f"Invoice: {invoice['invoice_id']}",
                    f"Trusted contact: {invoice['callback_ref']}",
                ],
                source,
            )
    except Exception as exc:
        # Error text from cloud SDKs may contain credentials, URLs, or headers.
        LOG.warning("Investigation unavailable for %s (%s)", run, type(exc).__name__)
        ledger.review(
            run,
            "unavailable",
            "No verified investigation result was received. Review the held payment using the vendor master contact.",
            [],
            source,
        )


async def process_run(ledger: Ledger, run: str) -> None:
    """Apply the change, enforce the release gate, and investigate the exception.

    Args:
        ledger: Durable payment and evidence ledger.
        run: Batch identifier.
    """
    await asyncio.sleep(1.2)
    ledger.change_beneficiary(run)
    await asyncio.sleep(1.2)
    ledger.gate(run)
    await investigate_run(ledger, run)


def schedule(ledger: Ledger, run: str) -> None:
    """Own a run task until it completes or the application shuts down.

    Args:
        ledger: Durable payment and evidence ledger.
        run: Batch identifier.
    """
    task: asyncio.Task[None] = asyncio.create_task(process_run(ledger, run))
    TASKS.add(task)
    task.add_done_callback(TASKS.discard)


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    """Resume partial batches and close local tasks at shutdown.

    Args:
        application: Current application instance.

    Yields:
        Control while the server accepts requests.
    """
    db_path: Path = Path(
        os.environ.get("BTW_DATABASE", ROOT / ".state" / "ledger.sqlite3")
    )
    ledger: Ledger = Ledger(db_path)
    application.state.ledger = ledger
    for run, phase, status in ledger.unfinished():
        if phase in ("seeded", "changed"):
            schedule(ledger, run)
        elif status == "pending":
            ledger.review(
                run,
                "unavailable",
                "The application restarted before a response was recorded. Verify using the contact on file.",
                [],
                "Interrupted investigation",
            )
    try:
        yield
    finally:
        tasks: list[asyncio.Task[None]] = list(TASKS)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


app: FastAPI = FastAPI(title="Before the Wire", lifespan=lifespan)
app.add_middleware(BrowserOriginMiddleware)
app.add_middleware(
    TrustedHostMiddleware,
    allowed_hosts=["localhost", "127.0.0.1", "[::1]"],
    www_redirect=False,
)
app.mount(
    "/static", StaticFiles(directory=ROOT / "static", check_dir=False), name="static"
)


@app.get("/", include_in_schema=False)
def dashboard() -> FileResponse:
    """Return the accounts payable exception desk."""
    return FileResponse(ROOT / "static" / "index.html")


@app.get("/api/lineage")
def stream_lineage() -> dict[str, Any]:
    """Return the console link and the live deployment's declared topic flow."""
    from btw.lineage import read_lineage

    return read_lineage()


@app.get("/api/state")
def latest() -> dict[str, Any]:
    """Return the current dashboard state."""
    return app.state.ledger.snapshot()


@app.get("/api/runs/{run_id}")
def specific(run_id: str) -> dict[str, Any]:
    """Return the state of one run.

    Args:
        run_id: Batch identifier.

    Raises:
        HTTPException: The identifier is unknown.
    """
    try:
        return app.state.ledger.snapshot(run_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.get("/api/runs/{run_id}/payments")
def released_payments(
    run_id: str, offset: int = Query(0, ge=0), limit: int = Query(20, ge=1, le=100)
) -> dict[str, Any]:
    """Page through the payments released in the selected batch.

    Args:
        run_id: Batch identifier.
        offset: Number of released invoices to skip.
        limit: Maximum page size.

    Returns:
        Receipted invoices and the total released count.

    Raises:
        HTTPException: The batch does not exist.
    """
    try:
        return app.state.ledger.released_payments(run_id, offset, limit)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.post("/api/runs", status_code=201)
async def start(body: dict[str, Any]) -> dict[str, Any]:
    """Create a batch and start its simulation.

    Args:
        body: Supplier ID, batch size, and local or live mode.

    Raises:
        HTTPException: An option is invalid.
    """
    ledger: Ledger = app.state.ledger
    supplier: Any = body.get("supplier_id")
    count: Any = body.get("count", 100)
    mode: Any = body.get("mode", "local")
    if (
        not isinstance(supplier, str)
        or type(count) is not int
        or not isinstance(mode, str)
    ):
        raise HTTPException(422, "Invalid supplier, count, or mode.")
    if mode == "live" and not live_readiness()[0]:
        raise HTTPException(503, SETUP_HELP)
    try:
        run: str = ledger.start(supplier, count, mode)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    schedule(ledger, run)
    return ledger.snapshot(run)


@app.post("/api/runs/{run_id}/verify")
def verify(run_id: str, body: dict[str, Any]) -> dict[str, Any]:
    """Record a simulated callback confirming an exact beneficiary version.

    Args:
        run_id: Batch identifier.
        body: Integer version confirmed by the trusted contact.

    Raises:
        HTTPException: No such batch, stale verification, or invalid input.
    """
    version: Any = body.get("version")
    if type(version) is not int:
        raise HTTPException(422, "An integer beneficiary version is required.")
    try:
        app.state.ledger.verify(run_id, version)
        return app.state.ledger.snapshot(run_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.websocket("/ws")
async def updates(socket: WebSocket, run_id: str | None = None) -> None:
    """Stream snapshot changes for the selected run or latest batch.

    Args:
        socket: Dashboard WebSocket.
        run_id: Optional batch identifier for a pinned dashboard.
    """
    await socket.accept()
    previous: dict[str, Any] | None = None
    try:
        while True:
            state: dict[str, Any] = app.state.ledger.snapshot(run_id)
            if state != previous:
                await socket.send_json(state)
                previous = state
            # Receive disconnect notifications even when the ledger is unchanged.
            try:
                message: dict[str, Any] = await asyncio.wait_for(socket.receive(), 0.3)
                if message["type"] == "websocket.disconnect":
                    break
            except asyncio.TimeoutError:
                pass
    except LookupError:
        await socket.close(code=1008)
    except WebSocketDisconnect:
        pass
