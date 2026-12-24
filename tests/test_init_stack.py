"""Unit tests for idempotent stack initialization in scripts/init_stack.py."""

from __future__ import annotations

import io
import json
import sys
import urllib.error
from pathlib import Path

import pytest
from kafka.errors import TopicAlreadyExistsError

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import init_stack  # noqa: E402


class _FakeS3:
    def __init__(self, existing: list[str]) -> None:
        self.existing = list(existing)
        self.created: list[str] = []

    def list_buckets(self) -> dict:
        return {"Buckets": [{"Name": name} for name in self.existing]}

    def create_bucket(self, Bucket: str) -> None:
        self.created.append(Bucket)
        self.existing.append(Bucket)


class _FakeAdmin:
    def __init__(self, *, exists: bool = False, partitions: int = 3, rf: int = 1) -> None:
        self.exists = exists
        self.partitions = partitions
        self.rf = rf
        self.create_called = False

    def create_topics(self, topics, validate_only: bool = False) -> None:
        self.create_called = True
        if self.exists:
            raise TopicAlreadyExistsError("already exists")

    def describe_topics(self, topics) -> list[dict]:
        return [
            {
                "partitions": [
                    {"replicas": [1] * self.rf}
                    for _ in range(self.partitions)
                ]
            }
        ]


class _FakeResp:
    def __init__(self, status: int = 200) -> None:
        self.status = status

    def __enter__(self) -> _FakeResp:
        return self

    def __exit__(self, *args: object) -> bool:
        return False


def test_ensure_bucket_idempotent() -> None:
    s3 = _FakeS3([])
    assert init_stack.ensure_bucket(s3, "warehouse") is True
    assert init_stack.ensure_bucket(s3, "warehouse") is False
    assert s3.created == ["warehouse"]


def test_ensure_topic_idempotent_and_validates_partitions() -> None:
    admin_new = _FakeAdmin(exists=False, partitions=3, rf=1)
    assert init_stack.ensure_topic(admin_new, "taxi.trips.raw", 3, 1) is True

    admin_exists = _FakeAdmin(exists=True, partitions=3, rf=1)
    assert init_stack.ensure_topic(admin_exists, "taxi.trips.raw", 3, 1) is False

    admin_bad = _FakeAdmin(exists=True, partitions=1, rf=1)
    with pytest.raises(RuntimeError, match="expected 3"):
        init_stack.ensure_topic(admin_bad, "taxi.trips.raw", 3, 1)


def test_ensure_namespaces_created_and_exists() -> None:
    seen: list[str] = []

    def fake_opener(req, timeout: int = 15):
        ns = json.loads(req.data.decode("utf-8"))["namespace"][0]
        seen.append(ns)
        if ns == "bronze":
            raise urllib.error.HTTPError(
                req.full_url, 409, "Conflict", hdrs=None, fp=io.BytesIO(b"already exists")
            )
        return _FakeResp(200)

    res = init_stack.ensure_namespaces(
        ("default", "bronze", "staging", "silver", "gold"),
        "http://catalog:8181",
        opener=fake_opener,
    )
    assert seen == ["default", "bronze", "staging", "silver", "gold"]
    assert res == {
        "default": "created",
        "bronze": "exists",
        "staging": "created",
        "silver": "created",
        "gold": "created",
    }


def test_ensure_namespace_raises_on_server_error() -> None:
    def fail_opener(req, timeout: int = 15):
        raise urllib.error.HTTPError(
            req.full_url, 500, "Internal Server Error", hdrs=None, fp=io.BytesIO(b"boom")
        )

    with pytest.raises(RuntimeError, match="HTTP 500"):
        init_stack.ensure_namespace("default", "http://catalog:8181", opener=fail_opener)
