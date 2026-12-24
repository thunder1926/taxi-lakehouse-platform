from pathlib import Path

import pyarrow.parquet as pq

from producer.replay import iter_events


FIXTURE = Path("tests/fixtures/yellow_tripdata_2024-01-first-100.parquet")


def test_fixture_has_real_source_rows_and_all_source_columns():
    parquet = pq.ParquetFile(FIXTURE)
    assert parquet.metadata.num_rows == 100
    assert "tpep_pickup_datetime" in parquet.schema_arrow.names


def test_start_end_slice_is_half_open_and_keeps_physical_row_ids():
    result = list(iter_events(FIXTURE, start_row=7, end_row=12, batch_size=3))
    assert [index for index, _ in result] == [7, 8, 9, 10, 11]
    assert [event["event_id"] for _, event in result] == [
        event["event_id"] for _, event in iter_events(FIXTURE, start_row=7, end_row=12, batch_size=20)
    ]


def test_end_row_before_start_fails():
    import pytest

    with pytest.raises(ValueError, match="start_row"):
        list(iter_events(FIXTURE, start_row=10, end_row=9))


def test_event_date_filter_keeps_event_id_and_physical_index():
    all_events = list(iter_events(FIXTURE, batch_size=25))
    jan_first = list(iter_events(FIXTURE, batch_size=25, event_date="2024-01-01"))
    assert len(jan_first) > 0
    # Every event yielded by the date filter must have matching event_id and index in the full set
    for idx, event in jan_first:
        assert event["tpep_pickup_datetime"].startswith("2024-01-01")
        assert all_events[idx][0] == idx
        assert all_events[idx][1]["event_id"] == event["event_id"]


def test_mutually_exclusive_event_date_and_outliers():
    import pytest

    with pytest.raises(ValueError, match="both"):
        list(iter_events(FIXTURE, event_date="2024-01-01", outliers=True))


class FakeProducer:
    def __init__(self, **kwargs):
        self.sent = []

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))

    def flush(self):
        pass

    def close(self):
        pass


class NoWait:
    def wait(self):
        pass


def _fake_event_iter(monkeypatch):
    monkeypatch.setattr(
        "producer.replay.iter_events",
        lambda *args, **kwargs: iter([(0, {"event_id": "fixture-event"})]),
    )


def test_result_directory_uses_environment_default(tmp_path, monkeypatch):
    from producer.replay import replay

    target = tmp_path / "env-results"
    monkeypatch.setenv("PRODUCER_RESULT_DIR", str(target))
    _fake_event_iter(monkeypatch)
    result = replay(
        file="unused.parquet", rate=1, topic="scratch-test-topic",
        producer_factory=FakeProducer, limiter=NoWait(),
    )
    assert result["status"] == "sent"
    assert Path(result["result_file"]).parent == target
    assert Path(result["result_file"]).is_file()


def test_result_directory_falls_back_to_writable_container_default(monkeypatch):
    from producer.replay import configured_result_dir

    monkeypatch.delenv("PRODUCER_RESULT_DIR", raising=False)
    assert configured_result_dir() == "/tmp/results"


def test_result_file_write_failure_warns_but_keeps_success(tmp_path, monkeypatch, caplog):
    from producer.replay import replay

    blocked = tmp_path / "not-a-directory"
    blocked.write_text("fixture")
    _fake_event_iter(monkeypatch)
    result = replay(
        file="unused.parquet", rate=1, topic="scratch-test-topic",
        result_dir=blocked / "results", producer_factory=FakeProducer,
        limiter=NoWait(),
    )
    assert result["status"] == "sent"
    assert "result_file" not in result
    assert "result_file_error" in result
    assert "Could not write producer result file" in caplog.text


def test_cli_result_dir_override_and_success_exit_code(monkeypatch, capsys):
    import sys
    from producer import cli

    seen = {}

    def fake_replay(**kwargs):
        seen.update(kwargs)
        return {"status": "sent", "rows_sent": 18, "result_file_error": "write failed"}

    monkeypatch.setattr(cli, "replay", fake_replay)
    monkeypatch.setattr(sys, "argv", ["producer", "--result-dir", "/tmp/cli-results", "--outliers"])
    assert cli.main() == 0
    assert seen["result_dir"] == "/tmp/cli-results"
    assert '"status": "sent"' in capsys.readouterr().out


