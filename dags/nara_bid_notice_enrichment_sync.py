import pendulum
from airflow.sdk import DAG
from mate_pipelines.bid_notice_enrichment.bid_notice_flow import (
    BID_NOTICE_COLLECTION_OPERATION,
    bid_notice_operation_tasks,
    build_bid_notice_flow,
)
from mate_pipelines.bid_notice_enrichment.collection_run_flow import (
    build_collection_run_flow,
    build_operation_finalization,
)
from mate_pipelines.bid_notice_enrichment.license_limit_flow import (
    LICENSE_LIMIT_COLLECTION_OPERATION,
    build_license_limit_flow,
    license_limit_operation_tasks,
)
from mate_pipelines.bid_notice_enrichment.participation_region_flow import (
    PARTICIPATION_REGION_COLLECTION_OPERATION,
    build_participation_region_flow,
    participation_region_operation_tasks,
)
from mate_pipelines.bid_notice_enrichment.purchase_item_flow import (
    PURCHASE_ITEM_COLLECTION_OPERATION,
    build_purchase_item_flow,
    purchase_item_operation_tasks,
)

KST = "Asia/Seoul"
DEFAULT_WINDOW_MINUTES = 30
DEFAULT_OVERLAP_MINUTES = 0
DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}
COLLECTION_RUN_OPERATIONS = [
    BID_NOTICE_COLLECTION_OPERATION,
    LICENSE_LIMIT_COLLECTION_OPERATION,
    PARTICIPATION_REGION_COLLECTION_OPERATION,
    PURCHASE_ITEM_COLLECTION_OPERATION,
]


with DAG(
    dag_id="nara_bid_notice_enrichment_sync",
    description=(
        "Collect bid notices, license limits, participation regions, and purchase items "
        "in one backend collection run."
    ),
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="*/30 * * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "window_minutes": DEFAULT_WINDOW_MINUTES,
        "overlap_minutes": DEFAULT_OVERLAP_MINUTES,
        "window_start": "",
        "window_end": "",
        "collection_mode": "INCREMENTAL",
        "bid_notice_num_of_rows": "",
        "license_limit_num_of_rows": "",
        "participation_region_num_of_rows": "",
        "purchase_item_num_of_rows": "",
        # BACKFILL 수동 실행에서만 true를 허용한다. 구매품목 작업 없이 Run을 만든다.
        "skip_purchase_items": False,
    },
    tags=[
        "mate",
        "nara",
        "bid-notice",
        "enrichment",
        "participation-region",
        "purchase-item",
    ],
) as dag:
    collection_run = build_collection_run_flow(COLLECTION_RUN_OPERATIONS)

    bid_notice_complete_result = build_bid_notice_flow(
        collection_run.collection_context,
        collection_run.readiness_task,
    )

    build_license_limit_flow(
        collection_run.collection_context,
        bid_notice_complete_result,
        collection_run.readiness_task,
    )
    build_participation_region_flow(
        collection_run.collection_context,
        bid_notice_complete_result,
        collection_run.readiness_task,
    )
    build_purchase_item_flow(
        collection_run.collection_context,
        bid_notice_complete_result,
    )

    bid_notice_notification = build_operation_finalization(bid_notice_operation_tasks(), dag)
    for operation_tasks in (
        license_limit_operation_tasks(), participation_region_operation_tasks(), purchase_item_operation_tasks(),
    ):
        build_operation_finalization(operation_tasks, dag, predecessor_notification=bid_notice_notification)
