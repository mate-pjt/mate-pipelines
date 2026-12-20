"""Shared BID_RESULT readiness, detail collection, and finalization graph."""

from datetime import timedelta
from typing import Any

from airflow.sdk import PokeReturnValue, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState

from mate_pipelines.bid_result.runtime import (
    SUCCESSFUL_OPERATION_STATUSES,
    batch_detail_targets,
    complete_bid_result_operation,
    create_detail_target_snapshot,
    fail_bid_result_operation,
    fetch_readiness,
    load_unresolved_targets,
    sync_direct_targets,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs

READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
BID_RESULT_PRIORITY_WEIGHT = 10
BID_RESULT_EXECUTION_TIMEOUT = timedelta(minutes=30)
BID_RESULT_NARA_RETRIES = 3
BID_RESULT_NARA_MAX_RETRY_DELAY = timedelta(minutes=4)
DETAIL_MAPPED_TASK_ID = "sync_detail_target"
FINALIZATION_TASK_IDS = {
    "wait_for_final_readiness",
    "complete_bid_result_operation",
    "assert_bid_result_terminal_status",
}


def failed_task_instance_count(task_ids: set[str]) -> int:
    """Count failed mapped and regular task instances in the current DagRun."""

    task_instance = get_current_context()["task_instance"]
    return task_instance.get_ti_count(
        dag_id=task_instance.dag_id,
        task_ids=sorted(task_ids),
        run_ids=[task_instance.run_id],
        states=[TaskInstanceState.FAILED, TaskInstanceState.UPSTREAM_FAILED],
    )


def collection_run_id(run: dict[str, object]) -> int:
    value = run.get("collectionRunId")
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise AirflowFailException(
            "BID_RESULT collection failed before a Collection Run was created"
        )
    return value


def build_bid_result_post_summary_flow(
    *,
    run: Any,
    run_task_id: str,
    summary_dependencies: tuple[Any, ...],
    required_nodes: tuple[Any, ...],
    summary_failed_task_ids: set[str],
    window_page_summaries: Any | None = None,
    detail_target_limit: int | None = None,
) -> None:
    """Attach the shared SUMMARY gate, DETAIL work, and terminal finalizer."""

    @task.sensor(
        task_id="wait_for_summary_readiness",
        mode="reschedule",
        poke_interval=READINESS_POKE_INTERVAL_SECONDS,
        timeout=READINESS_TIMEOUT_SECONDS,
        soft_fail=False,
        trigger_rule="all_done",
    )
    def wait_for_summary_readiness(
        run_value: dict[str, object],
        window_summaries: list[dict[str, object]] | None = None,
    ) -> PokeReturnValue:
        if failed_task_instance_count(summary_failed_task_ids) > 0:
            raise AirflowFailException("A mapped BID_RESULT SUMMARY task failed")
        readiness = fetch_readiness(collection_run_id(run_value))
        stage = readiness["bidResultStage"]
        summary = stage["summary"]

        if window_summaries is None:
            expected_target_count = int(run_value["selectedTargetCount"])
        else:
            expected_target_count = 0
            if len(window_summaries) != 3:
                raise AirflowFailException(
                    "BID_RESULT WINDOW first-page summaries are incomplete"
                )
            expected_payload_count = sum(
                int(summary_value["pageCount"])
                for summary_value in window_summaries
            )
            if int(summary["payloads"]["sourcePayloadCount"]) != expected_payload_count:
                raise AirflowFailException(
                    "Backend BID_RESULT WINDOW source payload count is inconsistent"
                )

        if int(summary["targets"]["selectedTargetCount"]) != expected_target_count:
            raise AirflowFailException(
                "Backend BID_RESULT SUMMARY target count is inconsistent"
            )
        if stage["detailTargetsFinalized"] is True:
            return PokeReturnValue(is_done=True)
        if stage["readyToFinalizeDetailTargets"] is True:
            return PokeReturnValue(is_done=True)
        pending_count = (
            int(summary["targets"]["pendingTargetCount"])
            + int(summary["payloads"]["pendingPayloadCount"])
        )
        if pending_count > 0:
            return PokeReturnValue(is_done=False)
        raise AirflowFailException("Backend BID_RESULT SUMMARY stage is inconsistent")

    @task(task_id="create_detail_target_snapshot")
    def create_detail_snapshot(run_value: dict[str, object]) -> dict[str, object]:
        return create_detail_target_snapshot(collection_run_id(run_value))

    @task(task_id="load_unresolved_detail_targets")
    def load_detail_targets(
        run_value: dict[str, object],
        snapshot: dict[str, object],
    ) -> list[list[dict[str, object]]]:
        selected_count = int(snapshot["selectedTargetCount"])
        if detail_target_limit is not None and selected_count > detail_target_limit:
            raise AirflowFailException(
                "BID_RESULT detail targets exceed the Backfill target limit"
            )
        targets = load_unresolved_targets(collection_run_id(run_value))
        if len(targets) > selected_count:
            raise AirflowFailException(
                "Backend BID_RESULT unresolved targets exceed the snapshot count"
            )
        if snapshot.get("duplicate") is False and len(targets) != selected_count:
            raise AirflowFailException(
                "Backend BID_RESULT unresolved targets do not match the new snapshot"
            )
        return batch_detail_targets(targets)

    @task(
        task_id=DETAIL_MAPPED_TASK_ID,
        do_xcom_push=False,
        **build_nara_http_task_kwargs(
            priority_weight=BID_RESULT_PRIORITY_WEIGHT,
            execution_timeout=BID_RESULT_EXECUTION_TIMEOUT,
            retries=BID_RESULT_NARA_RETRIES,
            max_retry_delay=BID_RESULT_NARA_MAX_RETRY_DELAY,
        ),
    )
    def sync_detail_target(targets: list[dict[str, object]]) -> None:
        retry_attempt = int(get_current_context()["task_instance"].try_number) > 1
        sync_direct_targets(targets, retry_attempt=retry_attempt)

    @task.sensor(
        task_id="wait_for_final_readiness",
        mode="reschedule",
        poke_interval=READINESS_POKE_INTERVAL_SECONDS,
        timeout=READINESS_TIMEOUT_SECONDS,
        soft_fail=False,
        trigger_rule="all_done",
    )
    def wait_for_final_readiness(
        run_value: dict[str, object],
        snapshot: dict[str, object],
    ) -> PokeReturnValue:
        if failed_task_instance_count({DETAIL_MAPPED_TASK_ID}) > 0:
            raise AirflowFailException("A mapped BID_RESULT DETAIL task failed")
        readiness = fetch_readiness(collection_run_id(run_value))
        stage = readiness["bidResultStage"]
        if stage["detailTargetsFinalized"] is not True:
            raise AirflowFailException(
                "Backend BID_RESULT detail target snapshot is not finalized"
            )
        if int(stage["selectedDetailTargetCount"]) != int(
            snapshot["selectedTargetCount"]
        ):
            raise AirflowFailException(
                "Backend BID_RESULT detail target count is inconsistent"
            )
        if readiness["readyToComplete"] is True:
            return PokeReturnValue(is_done=True)
        pending_count = int(readiness["pendingPayloadCount"])
        for phase_name in ("summary", "detail"):
            phase = stage[phase_name]
            pending_count += int(phase["targets"]["pendingTargetCount"])
            pending_count += int(phase["payloads"]["pendingPayloadCount"])
        if pending_count > 0:
            return PokeReturnValue(is_done=False)
        raise AirflowFailException("Backend BID_RESULT final stage is inconsistent")

    @task(task_id="complete_bid_result_operation")
    def complete_operation(run_value: dict[str, object]) -> dict[str, object]:
        return complete_bid_result_operation(collection_run_id(run_value))

    @task(task_id="assert_bid_result_terminal_status", retries=0, do_xcom_push=False)
    def assert_terminal_status(result: dict[str, object]) -> None:
        operation_status = result.get("operationStatus")
        if operation_status == "FAILED":
            raise AirflowFailException("Backend finalized BID_RESULT as FAILED")
        if operation_status not in SUCCESSFUL_OPERATION_STATUSES:
            raise AirflowFailException("Backend returned an invalid BID_RESULT status")

    @task.branch(task_id="choose_finalization_path", trigger_rule="all_done")
    def choose_finalization_path() -> str:
        task_instance = get_current_context()["task_instance"]
        complete_result = task_instance.xcom_pull(
            task_ids="complete_bid_result_operation"
        )
        if isinstance(complete_result, dict) and complete_result.get(
            "operationStatus"
        ) in SUCCESSFUL_OPERATION_STATUSES:
            return "skip_bid_result_failure"

        if failed_task_instance_count(
            {*summary_failed_task_ids, DETAIL_MAPPED_TASK_ID}
        ) > 0:
            return "fail_bid_result_operation"

        required_states = task_instance.get_task_states(
            dag_id=task_instance.dag_id,
            task_ids=sorted(FINALIZATION_TASK_IDS),
            run_ids=[task_instance.run_id],
        ).get(task_instance.run_id)
        if isinstance(required_states, dict) and set(required_states) == FINALIZATION_TASK_IDS:
            if all(
                state == TaskInstanceState.SUCCESS
                for state in required_states.values()
            ):
                return "skip_bid_result_failure"
        return "fail_bid_result_operation"

    @task(task_id="skip_bid_result_failure", do_xcom_push=False)
    def skip_failure() -> None:
        return None

    @task(task_id="fail_bid_result_operation", do_xcom_push=False)
    def fail_operation() -> None:
        task_instance = get_current_context()["task_instance"]
        run_value = task_instance.xcom_pull(task_ids=run_task_id)
        if not isinstance(run_value, dict):
            raise AirflowFailException(
                "BID_RESULT collection failed before a Collection Run was created"
            )
        failure_result = fail_bid_result_operation(collection_run_id(run_value))
        operation_status = failure_result.get("operationStatus")
        if operation_status in SUCCESSFUL_OPERATION_STATUSES:
            # complete commit 뒤 응답만 유실된 경우 Backend terminal 결과를 따른다.
            return
        if operation_status == "FAILED":
            raise AirflowFailException("BID_RESULT operation was finalized as failed")
        raise AirflowFailException(
            "Backend returned an invalid BID_RESULT failure terminal status"
        )

    if window_page_summaries is None:
        summary_readiness = wait_for_summary_readiness(run)
    else:
        summary_readiness = wait_for_summary_readiness(run, window_page_summaries)
    for dependency in summary_dependencies:
        dependency >> summary_readiness

    detail_snapshot = create_detail_snapshot(run)
    summary_readiness >> detail_snapshot
    detail_targets = load_detail_targets(run, detail_snapshot)
    detail_syncs = sync_detail_target.expand(targets=detail_targets)

    final_readiness = wait_for_final_readiness(run, detail_snapshot)
    detail_targets >> final_readiness
    detail_syncs >> final_readiness
    complete_result = complete_operation(run)
    final_readiness >> complete_result
    terminal_assertion = assert_terminal_status(complete_result)

    finalization_path = choose_finalization_path()
    for required_node in (
        *required_nodes,
        summary_readiness,
        detail_snapshot,
        detail_targets,
        detail_syncs,
        final_readiness,
        complete_result,
        terminal_assertion,
    ):
        required_node >> finalization_path

    finalization_path >> fail_operation()
    finalization_path >> skip_failure()
