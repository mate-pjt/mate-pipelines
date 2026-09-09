"""Airflow TaskFlow graph for scheduled BID_RESULT rechecks."""

from airflow.sdk import get_current_context, task

from mate_pipelines.bid_result.runtime import (
    build_scheduled_recheck_plan,
    create_scheduled_recheck_run,
    prepare_summary_targets,
    sync_direct_target,
)
from mate_pipelines.bid_result.shared_flow import (
    BID_RESULT_EXECUTION_TIMEOUT,
    BID_RESULT_NARA_MAX_RETRY_DELAY,
    BID_RESULT_NARA_RETRIES,
    BID_RESULT_PRIORITY_WEIGHT,
    build_bid_result_post_summary_flow,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs


SUMMARY_MAPPED_TASK_ID = "sync_summary_target"


def build_bid_result_recheck_flow() -> None:
    @task(task_id="build_recheck_plan")
    def build_recheck_plan() -> dict[str, object]:
        context = get_current_context()
        return build_scheduled_recheck_plan(
            context["data_interval_end"],
            context["params"].get("limit"),
        )

    @task(task_id="create_recheck_run")
    def create_recheck_run(plan: dict[str, object]) -> dict[str, object]:
        return create_scheduled_recheck_run(plan)

    @task(task_id="prepare_summary_targets")
    def prepare_summary_target_map(
        run: dict[str, object],
    ) -> list[dict[str, object]]:
        return prepare_summary_targets(run)

    @task(
        task_id=SUMMARY_MAPPED_TASK_ID,
        do_xcom_push=False,
        **build_nara_http_task_kwargs(
            priority_weight=BID_RESULT_PRIORITY_WEIGHT,
            execution_timeout=BID_RESULT_EXECUTION_TIMEOUT,
            retries=BID_RESULT_NARA_RETRIES,
            max_retry_delay=BID_RESULT_NARA_MAX_RETRY_DELAY,
        ),
    )
    def sync_summary_target(target: dict[str, object]) -> None:
        sync_direct_target(target)

    plan = build_recheck_plan()
    run = create_recheck_run(plan)
    summary_targets = prepare_summary_target_map(run)
    summary_syncs = sync_summary_target.expand(target=summary_targets)

    build_bid_result_post_summary_flow(
        run=run,
        run_task_id="create_recheck_run",
        summary_dependencies=(summary_targets, summary_syncs),
        required_nodes=(plan, run, summary_targets, summary_syncs),
        summary_failed_task_ids={SUMMARY_MAPPED_TASK_ID},
    )
