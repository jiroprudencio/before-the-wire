"""Read the local Confluent transport configuration and its last smoke receipt."""

import json
import os
from functools import lru_cache
from pathlib import Path
from typing import Any

from dotenv import dotenv_values

ROOT: Path = Path(__file__).resolve().parents[1]
CARD: Path = ROOT.parent / "quickstart-streamhouse/tmp/agentic-pit-decisions-card.env"
SMOKE_MARKER: Path = ROOT / ".state/cloud-ready.json"
REQUIRED_FIELDS: frozenset[str] = frozenset(
    {
        "ENVIRONMENT_ID",
        "CLUSTER_ID",
        "REGION",
        "KAFKA_BOOTSTRAP",
        "KAFKA_API_KEY",
        "KAFKA_API_SECRET",
        "SCHEMA_REGISTRY_URL",
        "SR_API_KEY",
        "SR_API_SECRET",
        "RTCE_API_KEY",
        "RTCE_API_SECRET",
    }
)
SETUP_HELP: str = (
    "Live Confluent requires the workshop credential card. Start Docker with "
    "compose.live.yaml alongside compose.yaml, or set F1_CREDS for Python."
)


def card_path() -> Path:
    """Return the configured credential card location."""
    return Path(os.environ.get("F1_CREDS") or CARD)


def transport_card(path: Path) -> dict[str, str]:
    """Read and validate the fields used by the Kafka, registry, and query clients.

    Args:
        path: Workshop credential card to read.

    Returns:
        The populated card fields with their workshop prefix removed.

    Raises:
        RuntimeError: A required field or the card itself is unavailable.
    """
    try:
        values: dict[str, str | None] = dotenv_values(path)
    except (OSError, UnicodeError) as exc:
        raise RuntimeError(SETUP_HELP) from exc
    card: dict[str, str] = {
        key.removeprefix("F1_"): value
        for key, value in values.items()
        if value and value.strip()
    }
    if not REQUIRED_FIELDS.issubset(card):
        raise RuntimeError(SETUP_HELP)
    return card


def deployment_scope(card: dict[str, str]) -> dict[str, str]:
    """Return public identifiers for the deployment used in a live investigation.

    Args:
        card: Validated workshop transport card.

    Returns:
        Cluster, environment, and region for the smoke receipt.
    """
    return {
        "environment": card["ENVIRONMENT_ID"],
        "cluster": card["CLUSTER_ID"],
        "region": card["REGION"],
    }


def _signature(path: Path) -> tuple[int, int, int]:
    """Identify a file version for cached readiness checks.

    Args:
        path: File that holds a credential card or a smoke receipt.

    Returns:
        Modification time, creation or change time, and file size.
    """
    stat: os.stat_result = path.stat()
    return stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size


@lru_cache(maxsize=8)
def _card_scope(path: Path, _version: tuple[int, int, int]) -> dict[str, str] | None:
    """Cache the card's public scope without retaining credentials.

    Args:
        path: Credential card in this runtime.
        _version: File signature used as part of the cache key.

    Returns:
        The configured deployment identifiers, or None for an incomplete card.
    """
    try:
        return deployment_scope(transport_card(path))
    except RuntimeError:
        return None


@lru_cache(maxsize=8)
def _smoke_scope(path: Path, _version: tuple[int, int, int]) -> dict[str, str] | None:
    """Read the scope of a completed smoke check once per file version.

    Args:
        path: Smoke-check receipt in this runtime.
        _version: File signature used as part of the cache key.

    Returns:
        The verified deployment, or None for a missing or unscoped receipt.
    """
    try:
        evidence: Any = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if isinstance(evidence, dict) and (
        evidence.get("live_available") is True
        and evidence.get("mcp_query_confirmed") is True
    ):
        scope: Any = evidence.get("deployment")
        if isinstance(scope, dict):
            return scope
    return None


def live_readiness() -> tuple[bool, bool]:
    """Report local transport configuration and previous smoke verification.

    Returns:
        Whether a complete card is present and whether its deployment has a receipt.
    """
    path: Path = card_path()
    try:
        scope: dict[str, str] | None = _card_scope(path, _signature(path))
    except OSError:
        return False, False
    if scope is None:
        return False, False
    try:
        return True, scope == _smoke_scope(SMOKE_MARKER, _signature(SMOKE_MARKER))
    except OSError:
        return True, False
