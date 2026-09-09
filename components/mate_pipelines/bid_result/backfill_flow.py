"""Airflow TaskFlow graph for manual BID_RESULT Window Backfill."""

from airflow.sdk import get_current_context, task

from mate_pipelines.bid_result.backfill_runtime import (
    build_manual_backfill_plan,
    build_remaining_window_page_plans,
    build_window_first_page_plans,
    create_backfill_collection_run,
    sync_window_first_page,
    sync_window_remaining_page,
)
from mate_pipelines.bid_result.shared_flow import (
    BID_RESULT_EXECUTION_TIMEOUT,
    BID_RESULT_NARA_MAX_RETRY_DELAY,
    BID_RESULT_NARA_RETRIES,
    BID_RESULT_PRIORITY_WEIGHT,
    build_bid_result_post_summary_flow,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs


FIRST_PAGE_MAPPED_TASK_ID = "sync_window_first_page"
REMAINING_PAGE_MAPPED_TASK_ID = "sync_window_remaining_page"
MAX_DETAIL_TARGETS = 100


def build_bid_result_backfill_flow() -> None:
    @task(task_id="build_backfill_plan")
    def build_backfill_plan() -> dict[str, object]:
        context = get_current_context()
        return build_manual_backfill_plan(
            dict(context["params"]),
            str(context["run_id"]),
        )

    @task(task_id="create_backfill_run")
    def create_backfill_run(plan: dict[str, object]) -> dict[str, object]:
        return create_backfill_collection_run(plan)

    @task(task_id="build_window_first_page_plans")
    def build_first_page_plans(
        run: dict[str, object],
    ) -> list[dict[str, object]]:
        return build_window_first_page_plans(run)

    @task(
        task_id=FIRST_PAGE_MAPPED_TASK_ID,
        **build_nara_http_task_kwargs(
            priority_weight=BID_RESULT_PRIORITY_WEIGHT,
            execution_timeout=BID_RESULT_EXECUTION_TIMEOUT,
            retries=BID_RESULT_NARA_RETRIES,
            max_retry_delay=BID_RESULT_NARA_MAX_RETRY_DELAY,
        ),
    )
    def sync_first_page(plan: dict[str, object]) -> dict[str, object]:
        return sync_window_first_page(plan)

    @task(task_id="build_window_remaining_page_plans")
    def build_remaining_page_plans(
        first_page_summaries: list[dict[str, object]],
    ) -> list[dict[str, object]]:
        return build_remaining_window_page_plans(first_page_summaries)

    @task(
        task_id=REMAINING_PAGE_MAPPED_TASK_ID,
        do_xcom_push=False,
        **build_nara_http_task_kwargs(
            priority_weight=BID_RESULT_PRIORITY_WEIGHT,
            execution_timeout=BID_RESULT_EXECUTION_TIMEOUT,
            retries=BID_RESULT_NARA_RETRIES,
            max_retry_delay=BID_RESULT_NARA_MAX_RETRY_DELAY,
        ),
    )
    def sync_remaining_page(plan: dict[str, object]) -> None:
        sync_window_remaining_page(plan)

    backfill_plan = build_backfill_plan()
    run = create_backfill_run(backfill_plan)
    first_page_plans = build_first_page_plans(run)
    first_page_summaries = sync_first_page.expand(plan=first_page_plans)
    remaining_page_plans = build_remaining_page_plans(first_page_summaries)
    remaining_page_syncs = sync_remaining_page.expand(plan=remaining_page_plans)

    build_bid_result_post_summary_flow(
        run=run,
        run_task_id="create_backfill_run",
        summary_dependencies=(
            first_page_summaries,
            remaining_page_plans,
            remaining_page_syncs,
        ),
        required_nodes=(
            backfill_plan,
            run,
            first_page_plans,
            first_page_summaries,
            remaining_page_plans,
            remaining_page_syncs,
        ),
        summary_failed_task_ids={
            FIRST_PAGE_MAPPED_TASK_ID,
            REMAINING_PAGE_MAPPED_TASK_ID,
        },
        window_page_summaries=first_page_summaries,
        detail_target_limit=MAX_DETAIL_TARGETS,
    )
