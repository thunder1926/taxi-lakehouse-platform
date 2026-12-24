"""Wait for Kafka, catalog, and object-store connectivity before Spark starts.

This module uses only Python's standard library so it runs in the pinned Spark
image. The wait loop accepts injected probe, clock, sleep, and logging functions
for deterministic unit tests.
"""
from __future__ import annotations

import os
import socket
import sys
import time
from datetime import datetime, timezone
from typing import Callable, List, Optional, Sequence, Tuple
from urllib.error import URLError
from urllib.request import urlopen


Probe = Callable[[float], List[str]]
Clock = Callable[[], float]
Sleeper = Callable[[float], None]
Logger = Callable[[str], None]


class DependencyTimeout(RuntimeError):
    """Raised when dependencies did not become ready before the deadline."""


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _tcp_failure(name: str, host: str, port: int, timeout: float) -> Optional[str]:
    try:
        with socket.create_connection((host, port), timeout=max(0.05, timeout)):
            return None
    except OSError as exc:
        return "%s TCP %s:%s: %s: %s" % (name, host, port, type(exc).__name__, exc)


def dependency_probe(config: dict, deadline: float, clock: Clock = time.monotonic) -> List[str]:
    """Return the dependencies still failing, with connection time bounded."""
    failures = []

    def remaining_timeout() -> float:
        return min(config["connect_timeout"], max(0.05, deadline - clock()))

    catalog_host = config["catalog_host"]
    try:
        socket.getaddrinfo(catalog_host, config["catalog_port"], type=socket.SOCK_STREAM)
    except OSError as exc:
        failures.append("catalog DNS %s: %s: %s" % (catalog_host, type(exc).__name__, exc))
    else:
        url = "http://%s:%s%s" % (catalog_host, config["catalog_port"], config["catalog_path"])
        try:
            with urlopen(url, timeout=remaining_timeout()) as response:
                if response.status != 200:
                    failures.append("catalog REST %s returned HTTP %s" % (url, response.status))
        except (OSError, URLError, ValueError) as exc:
            failures.append("catalog REST %s: %s: %s" % (url, type(exc).__name__, exc))

    kafka_failure = _tcp_failure("Kafka", config["kafka_host"], config["kafka_port"], remaining_timeout())
    if kafka_failure:
        failures.append(kafka_failure)

    s3_failure = _tcp_failure("object store", config["s3_host"], config["s3_port"], remaining_timeout())
    if s3_failure:
        failures.append(s3_failure)
    return failures


def wait_for_dependencies(
    probe: Probe,
    timeout_seconds: float = 600,
    initial_backoff_seconds: float = 1,
    max_backoff_seconds: float = 10,
    sleep_fn: Sleeper = time.sleep,
    clock_fn: Clock = time.monotonic,
    log_fn: Logger = print,
    timestamp_fn: Callable[[], str] = utc_timestamp,
) -> float:
    """Retry ``probe(remaining_seconds)`` until success or the total deadline."""
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    if initial_backoff_seconds <= 0 or max_backoff_seconds <= 0:
        raise ValueError("backoff values must be positive")
    started = clock_fn()
    deadline = started + timeout_seconds
    backoff = initial_backoff_seconds
    attempt = 0
    last_failures = ["dependency probe has not run"]

    while True:
        remaining = deadline - clock_fn()
        if remaining <= 0:
            raise DependencyTimeout(
                "dependencies not ready after %.1f seconds (limit %.1f): %s"
                % (clock_fn() - started, timeout_seconds, "; ".join(last_failures))
            )

        attempt += 1
        last_failures = probe(remaining)
        elapsed = clock_fn() - started
        if not last_failures and elapsed <= timeout_seconds:
            log_fn("%s dependencies ready after %.1f seconds" % (timestamp_fn(), elapsed))
            return elapsed

        detail = "; ".join(last_failures) if last_failures else "ready after timeout"
        log_fn("%s dependency attempt %s failed: %s" % (timestamp_fn(), attempt, detail))
        remaining = deadline - clock_fn()
        if remaining <= 0:
            raise DependencyTimeout(
                "dependencies not ready after %.1f seconds (limit %.1f): %s"
                % (clock_fn() - started, timeout_seconds, "; ".join(last_failures))
            )
        sleep_fn(min(backoff, remaining))
        backoff = min(backoff * 2, max_backoff_seconds)


def _positive_float(name: str, default: float) -> float:
    raw = os.getenv(name, str(default))
    value = float(raw)
    if value <= 0:
        raise ValueError("%s must be positive" % name)
    return value


def config_from_environment() -> dict:
    max_backoff = min(_positive_float("BRONZE_DEP_BACKOFF_MAX_SECONDS", 10), 10)
    initial_backoff = min(_positive_float("BRONZE_DEP_BACKOFF_INITIAL_SECONDS", 1), max_backoff)
    return {
        "catalog_host": os.getenv("BRONZE_DEP_CATALOG_HOST", "catalog"),
        "catalog_port": int(os.getenv("BRONZE_DEP_CATALOG_PORT", "8181")),
        "catalog_path": os.getenv("BRONZE_DEP_CATALOG_PATH", "/v1/config"),
        "kafka_host": os.getenv("BRONZE_DEP_KAFKA_HOST", "kafka"),
        "kafka_port": int(os.getenv("BRONZE_DEP_KAFKA_PORT", "29092")),
        "s3_host": os.getenv("BRONZE_DEP_S3_HOST", "seaweedfs"),
        "s3_port": int(os.getenv("BRONZE_DEP_S3_PORT", "8333")),
        "timeout": _positive_float("BRONZE_DEP_WAIT_LIMIT_SECONDS", 600),
        "initial_backoff": initial_backoff,
        "max_backoff": max_backoff,
        "connect_timeout": _positive_float("BRONZE_DEP_CONNECT_TIMEOUT_SECONDS", 5),
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    command = list(sys.argv[1:] if argv is None else argv)
    if not command:
        print("wait_for_dependencies requires a command after --", file=sys.stderr, flush=True)
        return 2
    try:
        config = config_from_environment()

        def probe(remaining: float) -> List[str]:
            deadline = time.monotonic() + remaining
            return dependency_probe(config, deadline)

        wait_for_dependencies(
            probe,
            timeout_seconds=config["timeout"],
            initial_backoff_seconds=config["initial_backoff"],
            max_backoff_seconds=config["max_backoff"],
            log_fn=lambda line: print(line, flush=True),
        )
    except DependencyTimeout as exc:
        print("%s dependency wait timeout: %s" % (utc_timestamp(), exc), file=sys.stderr, flush=True)
        return 1
    except (OSError, ValueError) as exc:
        print("%s dependency wait configuration error: %s: %s" % (utc_timestamp(), type(exc).__name__, exc), file=sys.stderr, flush=True)
        return 2

    os.execvp(command[0], command)
    return 127


if __name__ == "__main__":
    raise SystemExit(main())
