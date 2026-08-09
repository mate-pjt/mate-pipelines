from airflow.sdk import PokeReturnValue, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState
from mate_pipelines.base_amount.window_runtime import (
    build_first_window_page_plan,
    build_remaining_window_page_plans,
    build_window_collection_context,
    complete_window_operation,
    create_window_collection_run,
    fail_window_operation,
    fetch_window_readiness,
    sync_window_page,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs


WINDOW_PRIORITY_WEIGHT = 50
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
REQUIRED_EXECUTION_TASK_IDS = {
    "build_collection_window",
    "create_collection_run",
    "build_first_base_amount_page_plan",
    "sync_first_base_amount_page",
    "build_remaining_base_amount_page_plans",
    "sync_remaining_base_amount_page",
    "wait_for_base_amount_readiness",
    "complete_base_amount_operation",
}
FAILURE_TASK_STATES = {
    TaskInstanceState.FAILED,
    TaskInstanceState.UPSTREAM_FAILED,
}


def build_window_flow() -> None:
    @task(task_id="build_collection_window")
    def build_collection_window() -> dict[str, object]:
        context = get_current_context()
        return build_window_collection_context(
            params=context["params"],
            logical_date=context["logical_date"],
        )

    @task(task_id="create_collection_run")
    def create_backend_collection_run(
        collection_window: dict[str, object],
    ) -> dict[str, object]:
        return create_window_collection_run(collection_window)

    @task(task_id="build_first_base_amount_page_plan")
    def build_first_base_amount_page_plan(
        collection_context: dict[str, object],
    ) -> dict[str, object]:
        return build_first_window_page_plan(collection_context)

    @task(
        task_id="sync_first_base_amount_page",
        **build_nara_http_task_kwargs(priority_weight=WINDOW_PRIORITY_WEIGHT),
    )
    def sync_first_base_amount_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return sync_window_page(collection_plan)

    @task(task_id="build_remaining_base_amount_page_plans")
    def build_remaining_base_amount_page_plans_task(
        collection_plan: dict[str, object],
        first_page_result: dict[str, object],
    ) -> list[dict[str, object]]:
        return build_remaining_window_page_plans(
            collection_plan,
            first_page_result,
        )

    @task(
        task_id="sync_remaining_base_amount_page",
        do_xcom_push=False,
        **build_nara_http_task_kwargs(priority_weight=WINDOW_PRIORITY_WEIGHT),
    )
    def sync_remaining_base_amount_page(
        collection_plan: dict[str, object],
    ) -> None:
        sync_window_page(collection_plan)

    @task.sensor(
        task_id="wait_for_base_amount_readiness",
        mode="reschedule",
        poke_interval=READINESS_POKE_INTERVAL_SECONDS,
        timeout=READINESS_TIMEOUT_SECONDS,
        soft_fail=False,
        trigger_rule="none_failed_min_one_success",
    )
    def wait_for_base_amount_readiness(
        collection_context: dict[str, object],
    ) -> PokeReturnValue:
        collection_run_id = int(collection_context["collectionRunId"])
        readiness_payload = fetch_window_readiness(collection_run_id)

        if int(readiness_payload["failedPayloadCount"]) > 0:
            raise AirflowFailException(
                "Backend base-amount operation contains failed source payload jobs"
            )
        if int(readiness_payload["pendingPayloadCount"]) > 0:
            return PokeReturnValue(is_done=False)
        if readiness_payload["readyToComplete"] is True:
            return PokeReturnValue(is_done=True)

        raise AirflowFailException(
            "Backend base-amount operation readiness state is inconsistent"
        )

    @task(task_id="complete_base_amount_operation", do_xcom_push=False)
    def complete_base_amount_operation_task(
        collection_context: dict[str, object],
    ) -> None:
        complete_window_operation(int(collection_context["collectionRunId"]))

    @task.branch(
        task_id="choose_base_amount_finalization_path",
        trigger_rule="all_done",
    )
    def choose_base_amount_finalization_path() -> str:
        context = get_current_context()
        task_instance = context["task_instance"]
        task_states_by_run = task_instance.get_task_states(
            dag_id=task_instance.dag_id,
            task_ids=sorted(REQUIRED_EXECUTION_TASK_IDS),
            run_ids=[task_instance.run_id],
        )
        run_task_states = task_states_by_run.get(task_instance.run_id)
        if not isinstance(run_task_states, dict):
            return "fail_base_amount_operation"

        observed_task_ids = {
            required_task_id
            for required_task_id in REQUIRED_EXECUTION_TASK_IDS
            if any(
                state_key == required_task_id
                or (
                    state_key.startswith(f"{required_task_id}_")
                    and state_key.removeprefix(f"{required_task_id}_").isdecimal()
                )
                for state_key in run_task_states
            )
        }
        if observed_task_ids != REQUIRED_EXECUTION_TASK_IDS:
            return "fail_base_amount_operation"

        has_required_failure = any(
            task_state in FAILURE_TASK_STATES
            for task_state in run_task_states.values()
        )
        if has_required_failure:
            return "fail_base_amount_operation"

        # A zero-length mapped task is SKIPPED and remains on the success path.
        return "skip_base_amount_failure"

    @task(task_id="skip_base_amount_failure", do_xcom_push=False)
    def skip_base_amount_failure() -> None:
        return None

    @task(task_id="fail_base_amount_operation", do_xcom_push=False)
    def fail_base_amount_operation_task() -> None:
        task_instance = get_current_context()["task_instance"]
        collection_context = task_instance.xcom_pull(
            task_ids="create_collection_run"
        )
        if not isinstance(collection_context, dict):
            raise AirflowFailException(
                "Base-amount WINDOW failed before a Collection Run was created"
            )

        collection_run_id = collection_context.get("collectionRunId")
        if (
            not isinstance(collection_run_id, int)
            or isinstance(collection_run_id, bool)
            or collection_run_id < 1
        ):
            raise AirflowFailException(
                "Base-amount WINDOW failed before a Collection Run was created"
            )

        fail_window_operation(collection_run_id)
        raise AirflowFailException(
            "Base-amount WINDOW operation was finalized as failed"
        )

    collection_window = build_collection_window()
    collection_context = create_backend_collection_run(collection_window)
    first_page_plan = build_first_base_amount_page_plan(collection_context)
    first_page_result = sync_first_base_amount_page(first_page_plan)
    remaining_page_plans = build_remaining_base_amount_page_plans_task(
        first_page_plan,
        first_page_result,
    )
    remaining_page_syncs = sync_remaining_base_amount_page.expand(
        collection_plan=remaining_page_plans,
    )

    readiness = wait_for_base_amount_readiness(collection_context)
    first_page_result >> readiness
    remaining_page_syncs >> readiness

    complete = complete_base_amount_operation_task(collection_context)
    readiness >> complete

    finalization_path = choose_base_amount_finalization_path()
    for required_node in (
        collection_window,
        collection_context,
        first_page_plan,
        first_page_result,
        remaining_page_plans,
        remaining_page_syncs,
        readiness,
        complete,
    ):
        required_node >> finalization_path

    failure_finalizer = fail_base_amount_operation_task()
    skipped_failure = skip_base_amount_failure()
    finalization_path >> failure_finalizer
    finalization_path >> skipped_failure
