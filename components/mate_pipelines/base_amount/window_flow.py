from airflow.sdk import PokeReturnValue, get_current_context, task, task_group
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState
from mate_pipelines.base_amount.window_runtime import (
    build_first_window_page_plan,
    build_business_window_collection_context,
    build_remaining_window_page_plans,
    build_window_collection_context,
    complete_window_operation,
    create_window_collection_run,
    fail_window_operation,
    fetch_window_readiness,
    sync_window_page,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.base_amount_payloads import BASE_AMOUNT_SOURCE_CONFIGS


WINDOW_PRIORITY_WEIGHT = 50
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
WINDOW_TASK_GROUP_IDS = {
    "CONSTRUCTION": "construction",
    "GOODS": "goods",
    "SERVICE": "service",
}
REQUIRED_GROUP_EXECUTION_TASK_IDS = {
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
    """공유 WINDOW 뒤에 업무별 독립 수집·완료·실패 경로를 선언한다."""

    @task(task_id="build_collection_window")
    def build_collection_window() -> dict[str, object]:
        """한 DagRun에서 세 업무가 공유할 결정적 조회 구간을 만든다."""

        context = get_current_context()
        return build_window_collection_context(
            params=context["params"],
            logical_date=context["logical_date"],
        )

    @task_group(group_id="base_amount_business")
    def build_business_flow(
        collection_window: dict[str, object],
        business_type: str,
        task_group_id: str,
    ) -> None:
        """업무 하나의 Run, pagination, readiness와 terminal 경로를 격리한다."""

        @task(task_id="create_collection_run")
        def create_backend_collection_run(
            collection_window: dict[str, object],
        ) -> dict[str, object]:
            """공유 WINDOW에서 업무별 key를 만든 뒤 독립 Backend Run을 연다."""

            business_window = build_business_window_collection_context(
                collection_window,
                business_type,
            )
            return create_window_collection_run(business_window)

        @task(task_id="build_first_base_amount_page_plan")
        def build_first_base_amount_page_plan(
            collection_context: dict[str, object],
        ) -> dict[str, object]:
            """업무별 첫 페이지를 작은 deterministic plan으로 만든다."""

            return build_first_window_page_plan(collection_context)

        @task(
            task_id="sync_first_base_amount_page",
            **build_nara_http_task_kwargs(priority_weight=WINDOW_PRIORITY_WEIGHT),
        )
        def sync_first_base_amount_page(
            collection_plan: dict[str, object],
        ) -> dict[str, object]:
            """첫 원문 페이지를 수집·전달하고 pagination 제어값만 반환한다."""

            return sync_window_page(collection_plan)

        @task(task_id="build_remaining_base_amount_page_plans")
        def build_remaining_base_amount_page_plans_task(
            collection_plan: dict[str, object],
            first_page_result: dict[str, object],
        ) -> list[dict[str, object]]:
            """첫 페이지의 totalCount로 같은 업무의 page 2+ plan을 만든다."""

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
            """나머지 원문 페이지를 XCom 없이 Backend로 직접 전달한다."""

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
            """업무별 source Job이 terminal 성공인지 reschedule 방식으로 확인한다."""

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
            """readiness를 통과한 업무 Run만 Backend에서 완료한다."""

            complete_window_operation(int(collection_context["collectionRunId"]))

        @task.branch(
            task_id="choose_base_amount_finalization_path",
            trigger_rule="all_done",
        )
        def choose_base_amount_finalization_path() -> str:
            """현재 TaskGroup의 필수 상태만 조회해 failure endpoint 여부를 고른다."""

            context = get_current_context()
            task_instance = context["task_instance"]
            required_task_ids = {
                f"{task_group_id}.{task_id}"
                for task_id in REQUIRED_GROUP_EXECUTION_TASK_IDS
            }
            task_states_by_run = task_instance.get_task_states(
                dag_id=task_instance.dag_id,
                task_ids=sorted(required_task_ids),
                run_ids=[task_instance.run_id],
            )
            run_task_states = task_states_by_run.get(task_instance.run_id)
            failure_task_id = f"{task_group_id}.fail_base_amount_operation"
            if not isinstance(run_task_states, dict):
                return failure_task_id

            observed_task_ids = {
                required_task_id
                for required_task_id in required_task_ids
                if any(
                    state_key == required_task_id
                    or (
                        state_key.startswith(f"{required_task_id}_")
                        and state_key.removeprefix(
                            f"{required_task_id}_"
                        ).isdecimal()
                    )
                    for state_key in run_task_states
                )
            }
            if observed_task_ids != required_task_ids:
                return failure_task_id

            if any(
                task_state in FAILURE_TASK_STATES
                for task_state in run_task_states.values()
            ):
                return failure_task_id

            # 길이 0의 mapped task는 SKIPPED여도 해당 업무의 성공 경로다.
            return f"{task_group_id}.skip_base_amount_failure"

        @task(task_id="skip_base_amount_failure", do_xcom_push=False)
        def skip_base_amount_failure() -> None:
            """성공한 업무 Run에서는 failure API를 호출하지 않는다."""

            return None

        @task(task_id="fail_base_amount_operation", do_xcom_push=False)
        def fail_base_amount_operation_task() -> None:
            """현재 업무 Run만 FAILED로 확정한 뒤 DagRun 실패를 드러낸다."""

            task_instance = get_current_context()["task_instance"]
            collection_context = task_instance.xcom_pull(
                task_ids=f"{task_group_id}.create_collection_run"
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

    collection_window = build_collection_window()
    for source_config in BASE_AMOUNT_SOURCE_CONFIGS:
        task_group_id = WINDOW_TASK_GROUP_IDS[source_config.business_type]
        build_business_flow.override(group_id=task_group_id)(
            collection_window,
            source_config.business_type,
            task_group_id,
        )
