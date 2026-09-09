from airflow.sdk import get_current_context, task
from mate_pipelines.industry_master import sync_runtime
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs


def build_sync_flow() -> None:
    @task(task_id="build_industry_collection_plan")
    def build_industry_collection_plan() -> dict[str, object]:
        context = get_current_context()
        return sync_runtime.build_collection_plan(
            params=context["params"],
            logical_date=context["logical_date"],
        )

    @task(
        task_id="collect_first_industry_master_page",
        **build_nara_http_task_kwargs(),
    )
    def collect_first_industry_master_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return sync_runtime.collect_industry_master_page(collection_plan)

    @task(task_id="build_remaining_industry_page_plans")
    def build_remaining_industry_page_plans(
        collection_plan: dict[str, object],
        first_source_payload: dict[str, object],
    ) -> list[dict[str, object]]:
        return sync_runtime.build_remaining_page_plans(
            collection_plan,
            first_source_payload,
        )

    @task(
        task_id="collect_remaining_industry_master_page",
        **build_nara_http_task_kwargs(),
    )
    def collect_remaining_industry_master_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return sync_runtime.collect_industry_master_page(collection_plan)

    @task(task_id="post_first_industry_source_payload_to_backend")
    def post_first_industry_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return sync_runtime.post_industry_source_payload(source_payload)

    @task(task_id="post_remaining_industry_source_payload_to_backend")
    def post_remaining_industry_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return sync_runtime.post_industry_source_payload(source_payload)

    collection_plan = build_industry_collection_plan()
    first_source_payload = collect_first_industry_master_page(collection_plan)
    post_first_industry_source_payload(first_source_payload)

    remaining_page_plans = build_remaining_industry_page_plans(
        collection_plan,
        first_source_payload,
    )
    remaining_source_payloads = collect_remaining_industry_master_page.expand(
        collection_plan=remaining_page_plans,
    )
    post_remaining_industry_source_payload.expand(
        source_payload=remaining_source_payloads,
    )
