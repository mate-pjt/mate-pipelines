from airflow.sdk import get_current_context, task

from mate_pipelines.license_limit.target_runtime import (
    build_license_limit_collection_plan,
    build_license_limit_target_plans,
    build_remaining_page_plans,
    collect_license_limit_source_payload_for_plan,
    fetch_license_limit_targets,
    post_license_limit_source_payload_to_backend,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs


def build_target_flow() -> None:
    @task(task_id="build_license_limit_collection_plan")
    def build_collection_plan() -> dict[str, object]:
        context = get_current_context()
        return build_license_limit_collection_plan(context["params"])

    @task(task_id="fetch_license_limit_collection_targets")
    def fetch_targets(
        collection_plan: dict[str, object],
    ) -> list[dict[str, object]]:
        return fetch_license_limit_targets(collection_plan)

    @task(task_id="build_license_limit_target_plans")
    def build_target_plans(
        target_bid_notices: list[dict[str, object]],
        collection_plan: dict[str, object],
    ) -> list[dict[str, object]]:
        return build_license_limit_target_plans(
            target_bid_notices,
            collection_plan,
        )

    @task(
        task_id="collect_first_license_limit_source_payload",
        **build_nara_http_task_kwargs(),
    )
    def collect_first_source_payload(
        target_plan: dict[str, object],
    ) -> dict[str, object]:
        return collect_license_limit_source_payload_for_plan(target_plan)

    @task(
        task_id="collect_remaining_license_limit_source_payload",
        **build_nara_http_task_kwargs(),
    )
    def collect_remaining_source_payload(
        target_plan: dict[str, object],
    ) -> dict[str, object]:
        return collect_license_limit_source_payload_for_plan(target_plan)

    @task(task_id="post_first_license_limit_source_payload_to_backend")
    def post_first_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return post_license_limit_source_payload_to_backend(source_payload)

    @task(task_id="post_remaining_license_limit_source_payload_to_backend")
    def post_remaining_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return post_license_limit_source_payload_to_backend(source_payload)

    @task(task_id="build_remaining_license_limit_page_plans")
    def build_remaining_page_plans_task(
        first_source_payloads: list[dict[str, object]],
    ) -> list[dict[str, object]]:
        return build_remaining_page_plans(first_source_payloads)

    collection_plan = build_collection_plan()
    target_bid_notices = fetch_targets(collection_plan)
    target_plans = build_target_plans(target_bid_notices, collection_plan)
    first_source_payloads = collect_first_source_payload.expand(
        target_plan=target_plans,
    )
    post_first_source_payload.expand(source_payload=first_source_payloads)

    remaining_page_plans = build_remaining_page_plans_task(first_source_payloads)
    remaining_source_payloads = collect_remaining_source_payload.expand(
        target_plan=remaining_page_plans,
    )
    post_remaining_source_payload.expand(source_payload=remaining_source_payloads)
