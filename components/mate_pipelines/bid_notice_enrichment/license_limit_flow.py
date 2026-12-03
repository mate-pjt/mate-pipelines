from typing import Any

from airflow.sdk import task, task_group

from mate_pipelines.backend.client import get_total_notice_count
from mate_pipelines.bid_notice_enrichment.license_limit_runtime import (
    LICENSE_LIMIT_COLLECTION_OPERATION,
    complete_license_limit_operation_runtime,
    sync_license_limit_window_page,
)
from mate_pipelines.bid_notice_enrichment.operation_finalization import (
    CollectionBranch,
    MappedTask,
    OperationTasks,
)
from mate_pipelines.bid_notice_enrichment.page_lifecycle import wire_paginated_pages
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.client import InqryDiv
from mate_pipelines.nara.license_limit_collection import (
    build_remaining_license_limit_page_plans,
)

DEFAULT_PAGE_NO = 1


@task.branch(task_id="choose_license_limit_collection_path")
def choose_license_limit_collection_path(
    bid_notice_complete_result: dict[str, object],
) -> str:
    if get_total_notice_count(bid_notice_complete_result) == 0:
        return "skip_license_limit_collection"
    return "build_first_license_limit_page_plan"


@task(task_id="skip_license_limit_collection")
def skip_license_limit_collection() -> None:
    return None


@task(
    task_id="join_license_limit_collection",
    trigger_rule="none_failed_min_one_success",
)
def join_license_limit_collection() -> None:
    return None


@task(task_id="build_first_license_limit_page_plan")
def build_first_license_limit_page_plan(
    collection_context: dict[str, object],
) -> dict[str, object]:
    return {
        "queryWindow": collection_context["queryWindow"],
        "inqryDiv": InqryDiv.REGISTERED_AT.value,
        "pageNo": DEFAULT_PAGE_NO,
        "numOfRows": collection_context["licenseLimitNumOfRows"],
        "collectionRunId": collection_context["collectionRunId"],
        "collectionOperation": LICENSE_LIMIT_COLLECTION_OPERATION,
    }


@task(
    task_id="sync_first_license_limit_page",
    **build_nara_http_task_kwargs(),
)
def sync_first_license_limit_page(
    collection_plan: dict[str, object],
) -> dict[str, int]:
    return sync_license_limit_window_page(collection_plan)


@task(task_id="build_remaining_license_limit_page_plans")
def build_remaining_license_limit_page_plans_task(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    return build_remaining_license_limit_page_plans(
        collection_plan,
        first_page_result,
    )


@task(
    task_id="sync_remaining_license_limit_page",
    do_xcom_push=False,
    **build_nara_http_task_kwargs(),
)
def sync_remaining_license_limit_page(
    collection_plan: dict[str, object],
) -> None:
    sync_license_limit_window_page(collection_plan)


@task(task_id="complete_license_limit_operation")
def complete_license_limit_operation(
    collection_context: dict[str, object],
) -> dict[str, object]:
    return complete_license_limit_operation_runtime(collection_context)


@task_group(group_id="license_limit", prefix_group_id=False)
def build_license_limit_flow(
    collection_context: Any,
    bid_notice_complete_result: Any,
    readiness_task: Any,
) -> Any:
    """공고 완료 결과로 면허 수집/정상 empty를 분기하고 operation을 완료한다."""
    collection_path = choose_license_limit_collection_path(
        bid_notice_complete_result,
    )
    first_plan = build_first_license_limit_page_plan(collection_context)
    skipped_collection = skip_license_limit_collection()
    collection_path >> first_plan
    collection_path >> skipped_collection

    page_nodes = wire_paginated_pages(
        first_plan=first_plan,
        sync_first_page=sync_first_license_limit_page,
        build_remaining_plans=build_remaining_license_limit_page_plans_task,
        sync_remaining_page=sync_remaining_license_limit_page,
        delivered=join_license_limit_collection,
    )
    skipped_collection >> page_nodes.delivered

    readiness = readiness_task.override(
        task_id="wait_for_license_limit_readiness",
    )(
        collection_context,
        LICENSE_LIMIT_COLLECTION_OPERATION,
    )
    page_nodes.delivered >> readiness

    complete_result = complete_license_limit_operation(collection_context)
    readiness >> complete_result
    return complete_result


def license_limit_operation_tasks() -> OperationTasks:
    """면허 필수 경로와 공고 0건일 때만 허용되는 skip 경로를 명시한다."""
    collection_ids = ("build_first_license_limit_page_plan", "sync_first_license_limit_page",
                      "build_remaining_license_limit_page_plans", "sync_remaining_license_limit_page")
    return OperationTasks(
        LICENSE_LIMIT_COLLECTION_OPERATION,
        ("choose_license_limit_collection_path", "skip_license_limit_collection", *collection_ids,
         "join_license_limit_collection", "wait_for_license_limit_readiness", "complete_license_limit_operation"),
        "complete_license_limit_operation",
        (MappedTask("sync_remaining_license_limit_page", "build_remaining_license_limit_page_plans"),),
        (CollectionBranch("choose_license_limit_collection_path", collection_ids[0],
                          "skip_license_limit_collection", collection_ids),),
    )
