from airflow.sdk import PokeReturnValue, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState
from mate_pipelines.base_amount.recheck_runtime import (
    assert_recheck_terminal_status,
    build_recheck_plan,
    complete_recheck_targets,
    create_recheck_targets,
    fail_recheck_operation_runtime,
    is_recheck_ready,
    sync_recheck_target_runtime,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs


RECHECK_PRIORITY_WEIGHT = 10
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
# Backend targetSummary, not mapped Task state, decides whether target reports are missing.
REQUIRED_FINALIZATION_TASK_IDS = {
    "wait_for_recheck_readiness",
    "complete_recheck_operation",
}


def build_recheck_flow() -> None:
    @task(task_id="build_recheck_window")
    def build_recheck_window() -> dict[str, object]:
        context = get_current_context()
        return build_recheck_plan(
            anchor=context["data_interval_end"],
            limit=context["params"].get("limit"),
        )

    @task(task_id="create_recheck_run")
    def create_recheck_run(plan: dict[str, object]) -> list[dict[str, object]]:
        return create_recheck_targets(plan)

    @task(
        task_id="sync_recheck_target",
        do_xcom_push=False,
        **build_nara_http_task_kwargs(priority_weight=RECHECK_PRIORITY_WEIGHT),
    )
    def sync_recheck_target(target: dict[str, object]) -> None:
        sync_recheck_target_runtime(target)

    @task.sensor(
        task_id="wait_for_recheck_readiness",
        mode="reschedule",
        poke_interval=READINESS_POKE_INTERVAL_SECONDS,
        timeout=READINESS_TIMEOUT_SECONDS,
        soft_fail=False,
        trigger_rule="all_done",
    )
    def wait_for_recheck_readiness(
        recheck_targets: list[dict[str, object]],
    ) -> PokeReturnValue:
        if not recheck_targets:
            return PokeReturnValue(is_done=True)
        return PokeReturnValue(is_done=is_recheck_ready(recheck_targets))

    @task(task_id="complete_recheck_operation")
    def complete_recheck_operation(
        recheck_targets: list[dict[str, object]],
    ) -> dict[str, object]:
        return complete_recheck_targets(recheck_targets)

    @task(task_id="assert_recheck_complete_status", retries=0, do_xcom_push=False)
    def assert_recheck_complete_status(
        complete_result: dict[str, object],
    ) -> None:
        assert_recheck_terminal_status(complete_result)

    @task.branch(
        task_id="choose_recheck_finalization_path",
        trigger_rule="all_done",
    )
    def choose_recheck_finalization_path() -> str:
        task_instance = get_current_context()["task_instance"]
        recheck_targets = task_instance.xcom_pull(task_ids="create_recheck_run")
        if isinstance(recheck_targets, list) and not recheck_targets:
            return "skip_recheck_failure"

        task_states_by_run = task_instance.get_task_states(
            dag_id=task_instance.dag_id,
            task_ids=sorted(REQUIRED_FINALIZATION_TASK_IDS),
            run_ids=[task_instance.run_id],
        )
        run_task_states = task_states_by_run.get(task_instance.run_id)
        if not isinstance(run_task_states, dict):
            return "fail_recheck_operation"

        if set(run_task_states) != REQUIRED_FINALIZATION_TASK_IDS:
            return "fail_recheck_operation"
        if any(
            task_state != TaskInstanceState.SUCCESS
            for task_state in run_task_states.values()
        ):
            return "fail_recheck_operation"

        return "skip_recheck_failure"

    @task(task_id="skip_recheck_failure", do_xcom_push=False)
    def skip_recheck_failure() -> None:
        return None

    @task(task_id="fail_recheck_operation", do_xcom_push=False)
    def fail_recheck_operation() -> None:
        task_instance = get_current_context()["task_instance"]
        recheck_targets = task_instance.xcom_pull(task_ids="create_recheck_run")
        if not isinstance(recheck_targets, list) or not recheck_targets:
            raise AirflowFailException(
                "Automatic recheck failed before a Collection Run was created"
            )
        first_target = recheck_targets[0]
        if not isinstance(first_target, dict):
            raise AirflowFailException(
                "Automatic recheck failed before a Collection Run was created"
            )
        collection_run_id = first_target.get("collectionRunId")
        if (
            isinstance(collection_run_id, bool)
            or not isinstance(collection_run_id, int)
            or collection_run_id < 1
        ):
            raise AirflowFailException(
                "Automatic recheck failed before a Collection Run was created"
            )

        fail_recheck_operation_runtime(collection_run_id)
        raise AirflowFailException(
            "Automatic recheck operation was finalized as failed"
        )

    recheck_plan = build_recheck_window()
    recheck_targets = create_recheck_run(recheck_plan)
    target_syncs = sync_recheck_target.expand(target=recheck_targets)

    readiness = wait_for_recheck_readiness(recheck_targets)
    target_syncs >> readiness
    complete_result = complete_recheck_operation(recheck_targets)
    readiness >> complete_result
    status_assertion = assert_recheck_complete_status(complete_result)

    finalization_path = choose_recheck_finalization_path()
    for required_node in (
        recheck_plan,
        recheck_targets,
        target_syncs,
        readiness,
        complete_result,
        status_assertion,
    ):
        required_node >> finalization_path

    failure_finalizer = fail_recheck_operation()
    skipped_failure = skip_recheck_failure()
    finalization_path >> failure_finalizer
    finalization_path >> skipped_failure
