from typing import Any

from airflow.sdk import task, task_group
from mate_pipelines.bid_notice_enrichment.bid_notice_runtime import (
    BID_NOTICE_COLLECTION_OPERATION,
    complete_bid_notice_operation,
    sync_bid_notice_page,
)
from mate_pipelines.bid_notice_enrichment.page_lifecycle import wire_paginated_pages
from mate_pipelines.bid_notice_enrichment.operation_finalization import MappedTask, OperationTasks
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.bid_notice_collection import (
    build_remaining_bid_notice_plans,
)
from mate_pipelines.nara.bid_notice_sources import (
    BID_NOTICE_SOURCE_CONFIGS,
    get_bid_notice_source_config,
)
from mate_pipelines.nara.client import InqryDiv


DEFAULT_PAGE_NO = 1


@task
def build_first_bid_notice_page_plan(
    collection_context: dict[str, object],
    business_type: str,
    inqry_div: str,
) -> dict[str, object]:
    return {
        "queryWindow": collection_context["queryWindow"],
        "businessType": get_bid_notice_source_config(
            business_type
        ).business_type.value,
        "inqryDiv": InqryDiv(inqry_div).value,
        "pageNo": DEFAULT_PAGE_NO,
        "numOfRows": collection_context["bidNoticeNumOfRows"],
        "collectionRunId": collection_context["collectionRunId"],
        "collectionOperation": BID_NOTICE_COLLECTION_OPERATION,
    }


@task(**build_nara_http_task_kwargs())
def sync_first_bid_notice_page(
    collection_plan: dict[str, object],
) -> dict[str, int]:
    return sync_bid_notice_page(collection_plan)


@task
def build_remaining_bid_notice_page_plans_task(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    return build_remaining_bid_notice_plans(
        collection_plan,
        first_page_result,
    )


@task(do_xcom_push=False, **build_nara_http_task_kwargs())
def sync_remaining_bid_notice_page(
    collection_plan: dict[str, object],
) -> None:
    sync_bid_notice_page(collection_plan)


@task(
    trigger_rule="none_failed_min_one_success",
    do_xcom_push=False,
)
def join_bid_notice_query_pages() -> None:
    return None


@task(trigger_rule="all_success", do_xcom_push=False)
def join_bid_notice_business_pages() -> None:
    return None


@task(
    task_id="all_bid_notice_pages_delivered",
    trigger_rule="all_success",
    do_xcom_push=False,
)
def join_all_bid_notice_pages() -> None:
    return None


@task_group(group_id="collect_bid_notices")
def build_bid_notice_business_flow(
    collection_context: Any,
    business_type: str,
) -> Any:
    registered_first_plan = build_first_bid_notice_page_plan.override(
        task_id="build_registered_first_page_plan",
    )(
        collection_context,
        business_type,
        InqryDiv.REGISTERED_AT.value,
    )
    registered_nodes = wire_paginated_pages(
        first_plan=registered_first_plan,
        sync_first_page=sync_first_bid_notice_page.override(
            task_id="sync_registered_first_page",
        ),
        build_remaining_plans=build_remaining_bid_notice_page_plans_task.override(
            task_id="build_registered_remaining_page_plans",
        ),
        sync_remaining_page=sync_remaining_bid_notice_page.override(
            task_id="sync_registered_remaining_page",
        ),
        delivered=join_bid_notice_query_pages.override(
            task_id="registered_pages_delivered",
        ),
    )

    changed_first_plan = build_first_bid_notice_page_plan.override(
        task_id="build_changed_first_page_plan",
    )(
        collection_context,
        business_type,
        InqryDiv.CHANGED_AT.value,
    )
    changed_nodes = wire_paginated_pages(
        first_plan=changed_first_plan,
        sync_first_page=sync_first_bid_notice_page.override(
            task_id="sync_changed_first_page",
        ),
        build_remaining_plans=build_remaining_bid_notice_page_plans_task.override(
            task_id="build_changed_remaining_page_plans",
        ),
        sync_remaining_page=sync_remaining_bid_notice_page.override(
            task_id="sync_changed_remaining_page",
        ),
        delivered=join_bid_notice_query_pages.override(
            task_id="changed_pages_delivered",
        ),
    )

    business_pages_delivered = join_bid_notice_business_pages.override(
        task_id="business_pages_delivered",
    )()
    registered_nodes.delivered >> business_pages_delivered
    changed_nodes.delivered >> business_pages_delivered
    return business_pages_delivered


@task(task_id="complete_bid_notice_list_operation")
def complete_bid_notice_list_operation(
    collection_context: dict[str, object],
) -> dict[str, object]:
    return complete_bid_notice_operation(collection_context)


def build_bid_notice_flow(
    collection_context: Any,
    readiness_task: Any,
) -> Any:
    """공고 업무별 수집을 완료·readiness까지 연결하며 기존 병렬성을 보존한다."""
    business_joins = [
        build_bid_notice_business_flow.override(
            group_id=source_config.task_group_id,
        )(
            collection_context,
            source_config.business_type.value,
        )
        for source_config in BID_NOTICE_SOURCE_CONFIGS
    ]

    all_pages_delivered = join_all_bid_notice_pages()
    for business_join in business_joins:
        business_join >> all_pages_delivered

    readiness = readiness_task.override(
        task_id="wait_for_bid_notice_list_readiness",
        trigger_rule="all_success",
    )(
        collection_context,
        BID_NOTICE_COLLECTION_OPERATION,
    )
    all_pages_delivered >> readiness

    complete_result = complete_bid_notice_list_operation(collection_context)
    readiness >> complete_result
    return complete_result


def bid_notice_operation_tasks() -> OperationTasks:
    """등록·변경 페이지와 Run 생성까지 공고의 필수 실행 증거를 명시한다."""
    task_ids = ["build_collection_window", "create_collection_run",
                "all_bid_notice_pages_delivered", "wait_for_bid_notice_list_readiness",
                "complete_bid_notice_list_operation"]
    mapped = []
    for source in BID_NOTICE_SOURCE_CONFIGS:
        group = source.task_group_id
        task_ids.append(f"{group}.business_pages_delivered")
        for query in ("registered", "changed"):
            task_ids.extend(f"{group}.{suffix}" for suffix in (
                f"build_{query}_first_page_plan", f"sync_{query}_first_page",
                f"build_{query}_remaining_page_plans", f"sync_{query}_remaining_page",
                f"{query}_pages_delivered",
            ))
            mapped.append(MappedTask(f"{group}.sync_{query}_remaining_page",
                                     f"{group}.build_{query}_remaining_page_plans"))
    return OperationTasks(BID_NOTICE_COLLECTION_OPERATION, tuple(task_ids),
                          "complete_bid_notice_list_operation", tuple(mapped))
