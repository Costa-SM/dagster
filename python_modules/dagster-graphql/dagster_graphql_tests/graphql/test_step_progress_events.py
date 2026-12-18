import dagster as dg
from dagster._core.events import DagsterEventType
from dagster_graphql.implementation.events import from_dagster_event_record
from dagster_graphql.schema.logs.events import GrapheneExecutionStepProgressEvent
from dagster_graphql.test.utils import (
    define_out_of_process_context,
    execute_dagster_graphql,
    execute_dagster_graphql_subscription,
)


@dg.asset
def multi_bar_asset(context: dg.AssetExecutionContext):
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
    context.report_progress(
        completed=120,
        total=120,
        label="train",
        unit="blocks",
        description="done",
        min_interval_seconds=0,
    )
    context.report_progress(
        completed=42,
        label="streaming",
        unit="rows",
        min_interval_seconds=0,
    )
    return "ok"


defs = dg.Definitions(assets=[multi_bar_asset], executor=dg.in_process_executor)


RUN_PROGRESS_QUERY = """
query RunProgressQuery($runId: ID!) {
  runOrError(runId: $runId) {
    __typename
    ... on Run {
      stepStats {
        stepKey
        progress {
          label
          completed
          total
          unit
          description
          timestamp
        }
      }
      eventConnection {
        events {
          __typename
          ... on MessageEvent {
            eventType
            message
          }
          ... on StepEvent {
            stepKey
          }
          ... on ExecutionStepProgressEvent {
            label
            completed
            total
            unit
            description
          }
        }
      }
    }
  }
}
"""


PROGRESS_SUBSCRIPTION_QUERY = """
subscription ProgressLogsSubscription($runId: ID!) {
  pipelineRunLogs(runId: $runId) {
    __typename
    ... on PipelineRunLogsSubscriptionSuccess {
      messages {
        __typename
        ... on MessageEvent {
          eventType
        }
        ... on StepEvent {
          stepKey
        }
        ... on ExecutionStepProgressEvent {
          label
          completed
          total
          unit
          description
        }
      }
    }
  }
}
"""


def test_step_progress_graphql_events_stats_and_subscription():
    job_def = defs.resolve_implicit_global_asset_job_def()
    with dg.instance_for_test() as instance:
        result = job_def.execute_in_process(instance=instance)
        assert result.success

        # Direct unit check of from_dagster_event_record
        progress_records = [
            entry
            for entry in instance.all_logs(result.run_id)
            if entry.is_dagster_event
            and entry.get_dagster_event().event_type == DagsterEventType.STEP_PROGRESS
        ]
        assert len(progress_records) == 4
        graphene_event = from_dagster_event_record(progress_records[0], job_def.name)
        assert isinstance(graphene_event, GrapheneExecutionStepProgressEvent)
        assert graphene_event.label == "train"
        assert graphene_event.completed == 30.0
        assert graphene_event.total == 120.0
        assert graphene_event.unit == "blocks"
        assert graphene_event.description == "1.5/s"

        with define_out_of_process_context(__file__, "defs", instance) as context:
            gql_result = execute_dagster_graphql(
                context, RUN_PROGRESS_QUERY, variables={"runId": result.run_id}
            )
            sub_results = execute_dagster_graphql_subscription(
                context, PROGRESS_SUBSCRIPTION_QUERY, variables={"runId": result.run_id}
            )

    assert not gql_result.errors, gql_result.errors
    run_data = gql_result.data["runOrError"]

    # Step stats contain latest progress per label in insertion order
    [step_stats] = run_data["stepStats"]
    assert step_stats["stepKey"] == "multi_bar_asset"
    assert [
        (p["label"], p["completed"], p["total"], p["unit"], p["description"])
        for p in step_stats["progress"]
    ] == [
        ("train", 120.0, 120.0, "blocks", "done"),
        ("validation", 10.0, 50.0, "blocks", None),
        ("streaming", 42.0, None, "rows", None),
    ]
    assert all(
        isinstance(p["timestamp"], float) and p["timestamp"] > 0 for p in step_stats["progress"]
    )

    # Event connection returns every ExecutionStepProgressEvent
    progress_events = [
        e
        for e in run_data["eventConnection"]["events"]
        if e["__typename"] == "ExecutionStepProgressEvent"
    ]
    assert [
        (
            e["eventType"],
            e["stepKey"],
            e["label"],
            e["completed"],
            e["total"],
            e["unit"],
            e["description"],
        )
        for e in progress_events
    ] == [
        ("STEP_PROGRESS", "multi_bar_asset", "train", 30.0, 120.0, "blocks", "1.5/s"),
        ("STEP_PROGRESS", "multi_bar_asset", "validation", 10.0, 50.0, "blocks", None),
        ("STEP_PROGRESS", "multi_bar_asset", "train", 120.0, 120.0, "blocks", "done"),
        ("STEP_PROGRESS", "multi_bar_asset", "streaming", 42.0, None, "rows", None),
    ]

    # Subscription streams ExecutionStepProgressEvent messages
    assert len(sub_results) == 1
    assert not sub_results[0].errors, sub_results[0].errors
    sub_messages = [
        m
        for m in sub_results[0].data["pipelineRunLogs"]["messages"]
        if m["__typename"] == "ExecutionStepProgressEvent"
    ]
    assert len(sub_messages) == 4
    assert sub_messages[0] == {
        "__typename": "ExecutionStepProgressEvent",
        "eventType": "STEP_PROGRESS",
        "stepKey": "multi_bar_asset",
        "label": "train",
        "completed": 30.0,
        "total": 120.0,
        "unit": "blocks",
        "description": "1.5/s",
    }
