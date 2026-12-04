from datetime import timedelta

from airflow.sdk import PokeReturnValue, get_current_context, task

from mate_pipelines.industry_master import sync_runtime
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs

BACKEND_TASK_POLICY = {"retries": 1, "retry_delay": timedelta(seconds=60), "execution_timeout": timedelta(seconds=60)}
SENSOR_POLICY = {**BACKEND_TASK_POLICY, "mode": "reschedule", "poke_interval": 60, "soft_fail": False}


def build_sync_flow() -> None:
    """전체 페이지 전송을 합친 뒤 Backend의 최종 관계 게시만 성공 leaf로 연결한다."""
    @task(task_id="build_industry_collection_plan")
    def build_industry_collection_plan():
        """현재 실제 실행의 identity와 FULL 조건을 한 번 결정한다."""
        context = get_current_context()
        return sync_runtime.build_collection_plan(
            params=context["params"], logical_date=context.get("logical_date"),
            dag_id=getattr(context.get("dag"), "dag_id", None),
            run_id=getattr(context.get("dag_run"), "run_id", None),
        )

    @task(task_id="register_industry_sync_run", **BACKEND_TASK_POLICY)
    def register_industry_sync_run(plan):
        """원천 수집 전에 같은 실행의 Backend 회차를 확보한다."""
        return sync_runtime.register_industry_sync_run(plan)

    @task(
        task_id="collect_first_industry_master_page", show_return_value_in_logs=False, **build_nara_http_task_kwargs()
    )
    def collect_first_industry_master_page(collection_plan):
        """첫 원문을 보존용 XCom으로 전달하며 반환값 로그는 남기지 않는다."""
        return sync_runtime.collect_industry_master_page(collection_plan)

    @task(task_id="post_first_industry_source_payload_to_backend", **BACKEND_TASK_POLICY)
    def post_first_industry_source_payload(source_payload, collection_context):
        """첫 원문 접수와 검산이 끝난 receipt만 페이지 계획에 넘긴다."""
        return sync_runtime.post_industry_source_payload(source_payload, collection_context)

    @task(task_id="build_remaining_industry_page_plans")
    def build_remaining_industry_page_plans(collection_plan, first_receipt):
        """첫 페이지 접수 성공에 의존하여 고정 총수의 나머지 페이지를 계획한다."""
        return sync_runtime.build_remaining_page_plans(collection_plan, first_receipt)

    @task(
        task_id="collect_remaining_industry_master_page",
        show_return_value_in_logs=False,
        **build_nara_http_task_kwargs(),
    )
    def collect_remaining_industry_master_page(collection_plan):
        """나머지 페이지도 각각 수집 원문을 유지해 post 재시도에서 재수집하지 않는다."""
        return sync_runtime.collect_industry_master_page(collection_plan)

    @task(task_id="post_remaining_industry_source_payload_to_backend", **BACKEND_TASK_POLICY)
    def post_remaining_industry_source_payload(source_payload, collection_context, first_receipt):
        """각 원문을 같은 회차와 첫 총수에 대조한 뒤 접수 receipt만 반환한다."""
        return sync_runtime.post_industry_source_payload(source_payload, collection_context, first_receipt)

    @task(task_id="all_industry_pages_delivered", trigger_rule="none_failed_min_one_success", do_xcom_push=False)
    def all_industry_pages_delivered():
        """첫 접수·나머지 계획·모든 mapped 전송을 합치되 길이 0의 mapping은 허용한다."""
        return None

    @task.sensor(task_id="wait_for_industry_sync_readiness", timeout=30 * 60, **SENSOR_POLICY)
    def wait_for_industry_sync_readiness(collection_context, first_receipt):
        """Job이 처리 중이면 슬롯을 반환하고 완료 요청에 쓸 revision이 정해질 때까지 기다린다."""
        result = sync_runtime.fetch_industry_sync_readiness(collection_context, first_receipt)
        return PokeReturnValue(is_done=result is not None, xcom_value=result)

    @task.sensor(task_id="complete_industry_sync_run", timeout=10 * 60, **SENSOR_POLICY)
    def complete_industry_sync_run(collection_context, first_receipt, readiness):
        """고정 revision으로 게시를 확인하고 검산된 전체·부분 결과를 최종 성공으로 남긴다."""
        result = sync_runtime.complete_industry_sync_run(collection_context, first_receipt, readiness)
        return PokeReturnValue(is_done=result is not None, xcom_value=result)

    context = register_industry_sync_run(build_industry_collection_plan())
    first_source = collect_first_industry_master_page(context)
    first_receipt = post_first_industry_source_payload(first_source, context)
    remaining_plans = build_remaining_industry_page_plans(context, first_receipt)
    remaining_sources = collect_remaining_industry_master_page.expand(collection_plan=remaining_plans)
    remaining_receipts = post_remaining_industry_source_payload.partial(
        collection_context=context, first_receipt=first_receipt,
    ).expand(source_payload=remaining_sources)
    delivered = all_industry_pages_delivered()
    for producer in (first_receipt, remaining_plans, remaining_receipts):
        producer >> delivered
    readiness = wait_for_industry_sync_readiness(context, first_receipt)
    delivered >> readiness
    complete_industry_sync_run(context, first_receipt, readiness)
