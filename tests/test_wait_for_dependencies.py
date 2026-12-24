from __future__ import annotations

import pytest

from infra.wait_for_dependencies import DependencyTimeout, config_from_environment, wait_for_dependencies


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def test_wait_succeeds_after_transient_dependency_failures():
    clock = FakeClock()
    outcomes = iter([["catalog DNS unavailable"], ["Kafka TCP refused"], []])
    logs = []

    elapsed = wait_for_dependencies(
        lambda remaining: next(outcomes),
        timeout_seconds=30,
        initial_backoff_seconds=1,
        max_backoff_seconds=10,
        sleep_fn=clock.sleep,
        clock_fn=clock.monotonic,
        log_fn=logs.append,
        timestamp_fn=lambda: "2026-11-24T00:00:00Z",
    )

    assert elapsed == 3
    assert clock.sleeps == [1, 2]
    assert len(logs) == 3
    assert "dependencies ready after 3.0 seconds" in logs[-1]


def test_wait_exponential_backoff_caps_and_timeout_is_total():
    clock = FakeClock()
    logs = []

    with pytest.raises(DependencyTimeout, match="limit 7.0"):
        wait_for_dependencies(
            lambda remaining: ["catalog HTTP unavailable"],
            timeout_seconds=7,
            initial_backoff_seconds=1,
            max_backoff_seconds=3,
            sleep_fn=clock.sleep,
            clock_fn=clock.monotonic,
            log_fn=logs.append,
            timestamp_fn=lambda: "2026-11-24T00:00:00Z",
        )

    assert clock.sleeps == [1, 2, 3, 1]
    assert sum(clock.sleeps) == 7
    assert all("dependency attempt" in line for line in logs)


def test_zero_timeout_is_rejected_before_probe():
    called = False

    def probe(remaining):
        nonlocal called
        called = True
        return []

    with pytest.raises(ValueError, match="positive"):
        wait_for_dependencies(probe, timeout_seconds=0)
    assert not called


def test_environment_backoff_configuration_never_exceeds_ten_seconds(monkeypatch):
    monkeypatch.setenv("BRONZE_DEP_BACKOFF_INITIAL_SECONDS", "20")
    monkeypatch.setenv("BRONZE_DEP_BACKOFF_MAX_SECONDS", "30")

    config = config_from_environment()

    assert config["initial_backoff"] == 10
    assert config["max_backoff"] == 10
