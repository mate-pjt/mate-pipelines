from datetime import timedelta

from airflow.sdk import PokeReturnValue, get_current_context, task
from airflow.utils.state import TaskInstanceState

from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.purchase_item.manual_runtime import (
    assert_manual_terminal_status,
    claim_manual_request,
    collect_and_post_direct_pages,
    complete_manual_request,
    finalize_manual_orchestration_failure,
    is_purchase_item_ready,
    resolve_manual_request_conf,
)

READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
MANUAL_PRIORITY_WEIGHT = 100
MANUAL_EXECUTION_TIMEOUT = timedelta(minutes=30)
FINALIZATION_TASK_IDS = {
    "wait_for_purchase_item_readiness",
    "complete_manual_request",
    "assert_manual_terminal_status",
}


def build_manual_flow() -> None:
    @task(task_id="resolve_request_id")
    def resolve_request_id() -> dict[str, int]:
        dag_run = get_current_context().get("dag_run")
        return resolve_manual_request_conf(getattr(dag_run, "conf", None))

    @task(task_id="claim_manual_request")
    def claim_request(manual_conf: dict[str, int]) -> dict[str, object]:
        return claim_manual_request(manual_conf)

    @task(
        task_id="collect_and_post_direct_pages",
        do_xcom_push=False,
        **build_nara_http_task_kwargs(
            priority_weight=MANUAL_PRIORITY_WEIGHT,
            execution_timeout=MANUAL_EXECUTION_TIMEOUT,
        ),
    )
    def collect_pages(claim_context: dict[str, object]) -> None:
        collect_and_post_direct_pages(claim_context)

    @task.sensor(
        task_id="wait_for_purchase_item_readiness",
        mode="reschedule",
        poke_interval=READINESS_POKE_INTERVAL_SECONDS,
        timeout=READINESS_TIMEOUT_SECONDS,
        soft_fail=False,
    )
    def wait_for_readiness(claim_context: dict[str, object]) -> PokeReturnValue:
        return PokeReturnValue(is_done=is_purchase_item_ready(claim_context))

    @task(task_id="complete_manual_request")
    def complete_request(claim_context: dict[str, object]) -> dict[str, object]:
        return complete_manual_request(claim_context)

    @task(
        task_id="assert_manual_terminal_status",
        retries=0,
        do_xcom_push=False,
    )
    def assert_terminal_status(terminal_result: dict[str, object]) -> None:
        assert_manual_terminal_status(terminal_result)

    @task(
        task_id="finalize_manual_orchestration_failure",
        trigger_rule="all_done",
        retries=0,
        do_xcom_push=False,
    )
    def finalize_orchestration_failure() -> None:
        task_instance = get_current_context()["task_instance"]
        task_states_by_run = task_instance.get_task_states(
            dag_id=task_instance.dag_id,
            task_ids=sorted(FINALIZATION_TASK_IDS),
            run_ids=[task_instance.run_id],
        )
        run_task_states = task_states_by_run.get(task_instance.run_id)
        required_tasks_succeeded = (
            isinstance(run_task_states, dict)
            and set(run_task_states) == FINALIZATION_TASK_IDS
            and all(
                task_state == TaskInstanceState.SUCCESS
                for task_state in run_task_states.values()
            )
        )
        finalize_manual_orchestration_failure(
            required_tasks_succeeded=required_tasks_succeeded,
            claim_context=task_instance.xcom_pull(task_ids="claim_manual_request"),
            terminal_result=task_instance.xcom_pull(task_ids="complete_manual_request"),
        )

    manual_conf = resolve_request_id()
    claim_context = claim_request(manual_conf)
    collected = collect_pages(claim_context)
    readiness = wait_for_readiness(claim_context)
    collected >> readiness
    terminal_result = complete_request(claim_context)
    readiness >> terminal_result
    terminal_assertion = assert_terminal_status(terminal_result)

    finalizer = finalize_orchestration_failure()
    for required_node in (
        claim_context,
        collected,
        readiness,
        terminal_result,
        terminal_assertion,
    ):
        required_node >> finalizer
