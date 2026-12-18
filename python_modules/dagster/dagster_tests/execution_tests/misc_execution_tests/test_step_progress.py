import math
from unittest.mock import patch

import dagster as dg
import pytest
from dagster._check import CheckError, ParameterCheckError
from dagster._core.events import DagsterEventType, StepProgressData
from dagster._core.execution.stats import (
    RunStepKeyStatsSnapshot,
    RunStepProgress,
    build_run_step_stats_from_events,
    build_run_step_stats_snapshot_from_events,
)
from dagster._serdes import deserialize_value, serialize_value


def test_step_progress_validation():
    p = dg.StepProgress(completed=0, total=100, label="train", unit="blocks", description="1.5/s")
    assert p.completed == 0.0
    assert p.total == 100.0
    assert p.label == "train"
    assert p.unit == "blocks"
    assert p.description == "1.5/s"

    # Indeterminate progress (total=None) and empty string label normalized to None
    indeterminate = dg.StepProgress(completed=42, label="")
    assert indeterminate.completed == 42.0
    assert indeterminate.total is None
    assert indeterminate.label is None

    # completed > total is allowed (e.g. approximate totals)
    over = dg.StepProgress(completed=110, total=100)
    assert over.completed == 110.0
    assert over.total == 100.0

    with pytest.raises(CheckError, match="completed >= 0"):
        dg.StepProgress(completed=-1, total=10)

    with pytest.raises(CheckError, match="total > 0"):
        dg.StepProgress(completed=0, total=0)

    with pytest.raises(CheckError, match="total > 0"):
        dg.StepProgress(completed=0, total=-5)

    with pytest.raises(CheckError, match="finite"):
        dg.StepProgress(completed=math.nan, total=10)

    with pytest.raises(CheckError, match="finite"):
        dg.StepProgress(completed=1, total=math.inf)

    with pytest.raises(ParameterCheckError):
        dg.StepProgress(completed=True, total=10)  # type: ignore[arg-type]

    with pytest.raises(ParameterCheckError):
        dg.StepProgress(completed=1, total=True)  # type: ignore[arg-type]


def test_step_progress_serdes_round_trip():
    progress = dg.StepProgress(
        completed=30,
        total=120,
        label="train",
        unit="blocks",
        description="1.5 blocks/s",
    )
    assert deserialize_value(serialize_value(progress), dg.StepProgress) == progress

    data = StepProgressData(
        completed=30,
        total=120,
        label="train",
        unit="blocks",
        description="1.5 blocks/s",
    )
    assert deserialize_value(serialize_value(data), StepProgressData) == data

    stat_progress = RunStepProgress(
        label="train",
        completed=30,
        total=120,
        unit="blocks",
        description="1.5 blocks/s",
        timestamp=1234.5,
    )
    assert deserialize_value(serialize_value(stat_progress), RunStepProgress) == stat_progress

    snapshot = RunStepKeyStatsSnapshot(
        run_id="run-1",
        step_key="my_step",
        progress=[stat_progress],
    )
    assert deserialize_value(serialize_value(snapshot), RunStepKeyStatsSnapshot) == snapshot

    # Back-compat: snapshots serialized before `progress` existed unpack with empty progress.
    legacy_payload = (
        '{"__class__": "RunStepKeyStatsSnapshot", "run_id": "run-1", "step_key": "my_step"}'
    )
    unpacked = deserialize_value(legacy_payload, RunStepKeyStatsSnapshot)
    assert unpacked.progress == []


def test_report_progress_throttling():
    clock = [100.0]

    @dg.op
    def throttled_op(context: dg.OpExecutionContext):
        results = []
        # First event for default bar emits immediately
        results.append(context.report_progress(0, 100, unit="rows"))
        # Rapid intermediate updates within 2s are throttled
        clock[0] = 100.5
        results.append(context.report_progress(10, 100, unit="rows"))
        clock[0] = 101.9
        results.append(context.report_progress(50, 100, unit="rows"))
        # Independent label emits immediately without waiting for default bar's throttle
        results.append(context.report_progress(5, 20, label="validation", unit="batches"))
        # After 2s interval elapses, default bar emits
        clock[0] = 102.0
        results.append(context.report_progress(60, 100, unit="rows"))
        # Completion (completed >= total) flushes immediately even 0.1s after last emit
        clock[0] = 102.1
        results.append(context.report_progress(100, 100, unit="rows"))
        # Duplicate completion within throttle window does NOT flood
        clock[0] = 102.2
        results.append(context.report_progress(100, 100, unit="rows"))
        # If progress resets below total and completes again, new completion flushes immediately
        clock[0] = 102.3
        results.append(context.report_progress(10, 100, unit="rows"))
        clock[0] = 102.4
        results.append(context.report_progress(100, 100, unit="rows"))
        return results

    @dg.job
    def throttled_job():
        throttled_op()

    with (
        patch(
            "dagster._core.execution.context.op_execution_context.time.monotonic",
            side_effect=lambda: clock[0],
        ),
        dg.instance_for_test() as instance,
    ):
        result = throttled_job.execute_in_process(instance=instance)
        assert result.success
        assert result.output_for_node("throttled_op") == [
            True,
            False,
            False,
            True,
            True,
            True,
            False,
            False,
            True,
        ]
        progress_events = [
            e for e in result.all_events if e.event_type == DagsterEventType.STEP_PROGRESS
        ]
        assert [
            (e.step_progress_data.label, e.step_progress_data.completed) for e in progress_events
        ] == [
            (None, 0.0),
            ("validation", 5.0),
            (None, 60.0),
            (None, 100.0),
            (None, 100.0),
        ]


def test_report_progress_in_asset_and_log_event_and_yield():
    @dg.asset
    def progress_asset(context: dg.AssetExecutionContext):
        context.report_progress(
            completed=30,
            total=120,
            label="train",
            unit="blocks",
            description="1.5/s",
            min_interval_seconds=0,
        )
        context.report_progress(
            completed=10,
            total=50,
            label="validation",
            unit="blocks",
            min_interval_seconds=0,
        )
        context.log_event(
            dg.StepProgress(
                completed=120,
                total=120,
                label="train",
                unit="blocks",
                description="done",
            )
        )
        return 42

    @dg.op
    def yielding_op():
        yield dg.StepProgress(completed=5, unit="items")
        yield dg.Output(1)

    @dg.job
    def yielding_job():
        yielding_op()

    with dg.instance_for_test() as instance:
        asset_result = dg.materialize([progress_asset], instance=instance)
        assert asset_result.success

        progress_events = [
            e for e in asset_result.all_events if e.event_type == DagsterEventType.STEP_PROGRESS
        ]
        assert len(progress_events) == 3
        assert all(e.is_step_progress for e in progress_events)
        assert progress_events[0].message == "train: 25% (30/120 blocks) - 1.5/s"

        # Verify persisted step stats aggregate latest progress per label in insertion order
        step_stats = instance.get_run_step_stats(asset_result.run_id)
        assert len(step_stats) == 1
        assert [
            (p.label, p.completed, p.total, p.unit, p.description) for p in step_stats[0].progress
        ] == [
            ("train", 120.0, 120.0, "blocks", "done"),
            ("validation", 10.0, 50.0, "blocks", None),
        ]

        # Verify incremental snapshot matches full snapshot
        entries = list(instance.all_logs(asset_result.run_id))
        at_once = build_run_step_stats_snapshot_from_events(asset_result.run_id, entries)
        incremental = None
        for entry in entries:
            incremental = build_run_step_stats_snapshot_from_events(
                asset_result.run_id, [entry], incremental
            )
        assert incremental == at_once

        # Verify yielding StepProgress from generator op
        op_result = yielding_job.execute_in_process(instance=instance)
        assert op_result.success
        yielded_progress = [
            e for e in op_result.all_events if e.event_type == DagsterEventType.STEP_PROGRESS
        ]
        assert len(yielded_progress) == 1
        assert yielded_progress[0].step_progress_data == StepProgressData(
            completed=5, total=None, label=None, unit="items", description=None
        )
        assert yielded_progress[0].message == "Progress: 5 items"


def test_step_progress_resets_on_retry():
    attempt = {"count": 0}

    @dg.op(retry_policy=dg.RetryPolicy(max_retries=1))
    def flaky_op(context: dg.OpExecutionContext):
        attempt["count"] += 1
        if attempt["count"] == 1:
            context.report_progress(50, 100, label="phase_a", min_interval_seconds=0)
            context.report_progress(80, 100, label="phase_b", min_interval_seconds=0)
            raise RuntimeError("transient error")
        context.report_progress(10, 100, label="phase_a", min_interval_seconds=0)
        return "ok"

    @dg.job
    def flaky_job():
        flaky_op()

    with dg.instance_for_test() as instance:
        result = flaky_job.execute_in_process(instance=instance)
        assert result.success
        entries = list(instance.all_logs(result.run_id))
        step_stats = build_run_step_stats_from_events(result.run_id, entries)
        assert len(step_stats) == 1
        # phase_b from failed attempt was cleared on STEP_RESTARTED; only retry attempt's phase_a remains
        assert [(p.label, p.completed) for p in step_stats[0].progress] == [("phase_a", 10.0)]

        # Also verify incremental folding across retry reset
        at_once = build_run_step_stats_snapshot_from_events(result.run_id, entries)
        incremental = None
        for entry in entries:
            incremental = build_run_step_stats_snapshot_from_events(
                result.run_id, [entry], incremental
            )
        assert incremental == at_once


def test_direct_invocation_contexts():
    @dg.op
    def my_op(context: dg.OpExecutionContext):
        assert context.report_progress(0, 10, label="items") is True
        assert context.report_progress(1, 10, label="items") is False
        assert context.report_progress(10, 10, label="items") is True
        context.log_event(dg.StepProgress(completed=5, unit="extra"))
        return "done"

    op_ctx = dg.build_op_context()
    assert my_op(op_ctx) == "done"
    assert op_ctx.get_events() == [
        dg.StepProgress(completed=0, total=10, label="items"),
        dg.StepProgress(completed=10, total=10, label="items"),
        dg.StepProgress(completed=5, unit="extra"),
    ]

    # Re-invoking direct context resets throttle state cleanly
    assert my_op(op_ctx) == "done"
    assert len(op_ctx.get_events()) == 3

    @dg.asset
    def my_asset(context: dg.AssetExecutionContext):
        assert context.report_progress(0, 4, unit="chunks") is True
        assert context.report_progress(4, 4, unit="chunks") is True
        return 123

    asset_ctx = dg.build_asset_context()
    assert my_asset(asset_ctx) == 123
    assert asset_ctx.get_events() == [
        dg.StepProgress(completed=0, total=4, unit="chunks"),
        dg.StepProgress(completed=4, total=4, unit="chunks"),
    ]
