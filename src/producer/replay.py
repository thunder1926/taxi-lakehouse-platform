"""Batch-oriented Parquet replay; never materializes the full input file."""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable

import pyarrow.parquet as pq

from producer.events import row_to_event
from producer.rate import RateLimiter


LOGGER = logging.getLogger(__name__)
DEFAULT_RESULT_DIR = "/tmp/results"


def configured_result_dir() -> str:
    """Writable default in containers, overridable for CLI and Python callers."""
    return os.getenv("PRODUCER_RESULT_DIR") or DEFAULT_RESULT_DIR


def _get_pickup_date_str(pickup: Any) -> str | None:
    if pickup is None:
        return None
    if isinstance(pickup, (datetime, date)):
        return pickup.strftime("%Y-%m-%d")
    s = str(pickup).strip()
    return s[:10] if len(s) >= 10 else None


def iter_events(
    file: str | Path,
    *,
    start_row: int = 0,
    end_row: int | None = None,
    batch_size: int = 1024,
    event_date: str | None = None,
    outliers: bool = False,
):
    """Yield (physical row index, event) for the half-open [start, end) slice.
    
    If event_date is given (YYYY-MM-DD), yields only rows on that pickup date.
    If outliers is True, yields only rows whose pickup date is outside 2024-01-01..2024-01-31.
    event_id and physical row index are always derived from the source file and index,
    so row identity is invariant under filtering.
    """
    if start_row < 0 or (end_row is not None and end_row < start_row):
        raise ValueError("require 0 <= start_row <= end_row")
    if event_date and outliers:
        raise ValueError("Cannot specify both event_date and outliers")
    parquet = pq.ParquetFile(file)
    row_index = 0
    for batch in parquet.iter_batches(batch_size=batch_size):
        columns = batch.to_pylist()
        for offset, row in enumerate(columns):
            index = row_index + offset
            if index < start_row:
                continue
            if end_row is not None and index >= end_row:
                return
            if event_date or outliers:
                dt_str = _get_pickup_date_str(row.get("tpep_pickup_datetime"))
                if event_date and dt_str != event_date:
                    continue
                if outliers:
                    if dt_str is not None and "2024-01-01" <= dt_str <= "2024-01-31":
                        continue
            yield index, row_to_event(row, file, index)
        row_index += len(columns)


def replay(
    *,
    file: str | Path,
    rate: float,
    bootstrap_servers: str = "localhost:9092",
    topic: str = "taxi.trips.raw",
    max_rows: int | None = None,
    start_row: int = 0,
    end_row: int | None = None,
    event_date: str | None = None,
    outliers: bool = False,
    dry_run_output: str | Path | None = None,
    result_dir: str | Path | None = None,
    producer_factory: Callable[..., Any] | None = None,
    limiter: RateLimiter | None = None,
) -> dict[str, Any]:
    """Publish deterministic events and save measured run metadata."""
    if rate <= 0:
        raise ValueError("rate must be positive")
    if max_rows is not None and max_rows < 0:
        raise ValueError("max_rows must be non-negative")
    rate_limiter = limiter or RateLimiter(rate)
    args = {
        "file": str(file), "rate": rate, "max_rows": max_rows,
        "start_row": start_row, "end_row": end_row,
        "event_date": event_date, "outliers": outliers,
        "dry_run_output": str(dry_run_output) if dry_run_output else None,
        "bootstrap_servers": bootstrap_servers, "topic": topic,
    }
    started = time.monotonic()
    sent = 0
    error = None
    producer = None
    try:
        if dry_run_output:
            out_file = Path(dry_run_output)
            out_file.parent.mkdir(parents=True, exist_ok=True)
            with out_file.open("w", encoding="utf-8") as f:
                for row_index, event in iter_events(file, start_row=start_row, end_row=end_row, event_date=event_date, outliers=outliers):
                    if max_rows is not None and sent >= max_rows:
                        break
                    rate_limiter.wait()
                    f.write(json.dumps(event, separators=(",", ":"), ensure_ascii=False) + "\n")
                    sent += 1
        else:
            if producer_factory is None:
                from kafka import KafkaProducer

                producer_factory = KafkaProducer
            producer = producer_factory(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda value: json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
                acks="all",
                retries=5,
            )
            for row_index, event in iter_events(file, start_row=start_row, end_row=end_row, event_date=event_date, outliers=outliers):
                if max_rows is not None and sent >= max_rows:
                    break
                rate_limiter.wait()
                producer.send(topic, key=event["event_id"].encode("ascii"), value=event)
                sent += 1
            producer.flush()
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
    finally:
        if producer is not None:
            try:
                producer.close()
            except Exception as exc:
                if error is None:
                    error = f"{type(exc).__name__}: {exc}"
    elapsed = time.monotonic() - started
    result = {
        "status": "failed" if error else "sent",
        "rows_sent": sent,
        "elapsed_seconds": elapsed,
        "achieved_rate_rows_per_second": sent / elapsed if elapsed > 0 else None,
        "arguments": args,
    }
    if error:
        result["error"] = error
    result_path = Path(result_dir or configured_result_dir())
    try:
        result_path.mkdir(parents=True, exist_ok=True)
        timestamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime())
        output = result_path / f"producer_{timestamp}_{time.time_ns() % 1_000_000_000:09d}.json"
        output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        result["result_file"] = str(output)
    except OSError as exc:
        message = f"Could not write producer result file under {result_path}: {type(exc).__name__}: {exc}"
        LOGGER.warning(message)
        result["result_file_error"] = message
    return result
