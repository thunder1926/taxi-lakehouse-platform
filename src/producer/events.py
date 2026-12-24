"""Stable conversion of PyArrow values into versioned JSON event mappings."""

from __future__ import annotations

import hashlib
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping

from contract.event_schema import SCHEMA_VERSION


SCHEMA_ADDITIONS: dict[int, Mapping[str, Any]] = {
    1: {},
    # Future schema versions add event-level values here without changing the
    # source-row mapping or event-id algorithm.
}


def _json_value(value: Any) -> Any:
    """Convert Arrow/Python scalar values into JSON-safe, stable values."""
    if value is None:
        return None
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, bytes):
        return value.decode("utf-8")
    if hasattr(value, "as_py"):
        return _json_value(value.as_py())
    raise TypeError(f"Unsupported source value type: {type(value).__name__}")


def event_id(source_file: str | Path, row_index: int) -> str:
    """Hash the source basename and zero-based physical row index."""
    if row_index < 0:
        raise ValueError("row_index must be non-negative")
    identity = f"{Path(source_file).name}\0{row_index}".encode("utf-8")
    return hashlib.sha256(identity).hexdigest()


def row_to_event(
    row: Mapping[str, Any], source_file: str | Path, row_index: int
) -> dict[str, Any]:
    """Preserve all source fields and append deterministic v1 envelope fields."""
    source = {name: _json_value(value) for name, value in row.items()}
    pickup = row.get("tpep_pickup_datetime")
    event = {
        **source,
        "event_id": event_id(source_file, row_index),
        "event_time": _json_value(pickup),
        "schema_version": SCHEMA_VERSION,
    }
    event.update(SCHEMA_ADDITIONS[SCHEMA_VERSION])
    return event
