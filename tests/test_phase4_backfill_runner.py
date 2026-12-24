from __future__ import annotations

from scripts import phase4_backfill_runner as runner


def test_partition_order_and_batch_slices():
    assert len(runner.ORDER) == 32
    assert runner.ORDER[:16] == [f"2024-01-{day:02d}" for day in range(31, 15, -1)]
    assert runner.ORDER[16] == "outliers"
    assert runner.ORDER[17:] == [f"2024-01-{day:02d}" for day in range(15, 0, -1)]
    assert runner.BATCHES[1] == [f"2024-01-{day:02d}" for day in range(31, 23, -1)]
    assert runner.BATCHES[2] == [f"2024-01-{day:02d}" for day in range(23, 15, -1)]
    assert runner.BATCHES[3] == ["outliers"] + [f"2024-01-{day:02d}" for day in range(15, 8, -1)]
    assert runner.BATCHES[4] == [f"2024-01-{day:02d}" for day in range(8, 0, -1)]
    assert sum(map(len, runner.BATCHES.values())) == 32


def test_resume_only_skips_dagster_success_with_all_checks(monkeypatch):
    monkeypatch.setattr(runner, "run_info", lambda rid: {
        "status": "SUCCESS" if rid != "failed-check" else "SUCCESS",
        "eventConnection": {"events": [
            {"__typename": "AssetCheckEvaluationEvent", "evaluation": {"checkName": "check_a", "success": rid == "good"}},
            {"__typename": "AssetCheckEvaluationEvent", "evaluation": {"checkName": "check_b", "success": True}},
        ]},
    })
    state = {"partitions": {
        "2024-01-31": {"status": "SUCCESS", "run_id": "good"},
        "2024-01-30": {"status": "SUCCESS", "run_id": "failed-check"},
        "2024-01-29": {"status": "FAILURE", "run_id": "good"},
        "2024-01-28": {"status": "SUCCESS"},
    }}
    assert runner.verified_done(state) == {"2024-01-31"}


def test_sampler_wait_uses_deadline_and_does_not_add_processing_time():
    started = 100.0
    deadline = started + 2.0
    assert runner.sampler_wait_seconds(deadline, started + 0.5) == 1.5
    # If Docker sampling itself reaches/passes the deadline, the next sample
    # starts immediately instead of sleeping another two seconds.
    assert runner.sampler_wait_seconds(deadline, started + 2.3) == 0.0


def test_marts_run_only_once_after_all_partitions_and_can_be_skipped():
    complete = set(runner.ORDER)
    assert runner.should_run_marts({}, complete, False)
    assert not runner.should_run_marts({}, complete - {"outliers"}, False)
    assert not runner.should_run_marts({}, complete, True)
    assert not runner.should_run_marts({"marts": {"status": "SUCCESS", "run_id": "run-1"}}, complete, False)


def test_only_flag_rejects_unknown_partition(capsys):
    import sys

    import pytest
    with pytest.raises(SystemExit) as exc:
        old = sys.argv
        sys.argv = ["phase4_backfill_runner.py", "--only", "2024-02-99"]
        try:
            runner.main()
        finally:
            sys.argv = old
    assert exc.value.code == 2
    assert "Unknown partition key" in capsys.readouterr().err
