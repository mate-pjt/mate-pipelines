"""면허·지역의 기존 원천 수집기를 명시된 조회 범위와 동일 bound owner로 재사용한다."""

from collections.abc import Callable

from mate_pipelines.backfill.bound_contract import BoundContext, require
from mate_pipelines.backfill.bound_detail_client import stage_identity
from mate_pipelines.backfill.bound_target_pages import post_bound_source_payload
from mate_pipelines.backfill.page_runtime import BackfillRuntime
from mate_pipelines.backfill.planning import _key
from mate_pipelines.bid_notice_enrichment.page_lifecycle import sync_paginated_page
from mate_pipelines.nara.license_limit_payloads import (
    collect_license_limit_source_payload,
    collect_license_limit_window_source_payload,
    get_license_limit_total_count,
)
from mate_pipelines.nara.participation_region_payloads import (
    collect_participation_region_window_source_payload,
    get_participation_region_total_count,
)


def sync_bound_restriction_page(*, context: BoundContext, runtime: BackfillRuntime, operation: str,
                                collection_plan: dict, assert_claim_active: Callable[[], None],
                                collect_with_retry: Callable[[Callable[[], dict]], dict] | None = None) -> dict:
    """서버가 명시한 단건 또는 WINDOW 계획만 실행하며 미지원 지역 단건 조회를 추정하지 않는다."""
    stage_identity(context, operation)
    require(operation in {"LICENSE_LIMIT", "PARTICIPATION_REGION"} and type(collection_plan) is dict)
    page = collection_plan.get("pageNo")
    size = collection_plan.get("numOfRows")
    require(type(page) is int and 1 <= page <= 10000 and type(size) is int and 1 <= size <= 1000)
    scope = collection_plan.get("requestScope")
    require(scope in {"WINDOW", "BID_NOTICE"})
    if scope == "BID_NOTICE":
        require(operation == "LICENSE_LIMIT")
        for key in ("bidNtceNo", "bidNtceOrd"):
            require(type(collection_plan.get(key)) is str and bool(collection_plan[key].strip()))
    else:
        require(type(collection_plan.get("queryWindow")) is dict and collection_plan.get("inqryDiv") in {"1", "3"})
    url = runtime.source_urls.get(operation)
    require(type(url) is str and bool(url.strip()))

    def fetch():
        """재시도마다 lease를 확인하고 명시된 범위의 기존 collector 하나만 호출한다."""
        assert_claim_active()
        common = {"nara_base_url": url, "service_key": runtime.service_key, "page_no": page,
                  "num_of_rows": size, "timeout_seconds": 10}
        if scope == "BID_NOTICE":
            return collect_license_limit_source_payload(**common, bid_ntce_no=collection_plan["bidNtceNo"],
                bid_ntce_ord=collection_plan["bidNtceOrd"])
        collector = (
            collect_license_limit_window_source_payload
            if operation == "LICENSE_LIMIT"
            else collect_participation_region_window_source_payload
        )
        return collector(**common, query_window=collection_plan["queryWindow"], inqry_div=collection_plan["inqryDiv"],
            collection_run_id=context.claim.run_id, collection_operation=operation)

    def collect(_plan):
        """원문은 그대로 두고 같은 범위 시도의 반복 접수가 같은 원문 키로 수렴하게 한다."""
        payload = collect_with_retry(fetch) if collect_with_retry else fetch()
        require(type(payload) is dict and type(payload.get("requestKey")) is str)
        return {**payload, "requestKey": _key("bound-restriction-page", context.request_id, context.attempt_id,
            context.claim.run_id, operation, scope, collection_plan.get("inqryDiv"), payload["requestKey"])}

    return sync_paginated_page(
        collection_plan,
        collect_source_payload=collect,
        deliver_source_payload=lambda payload: post_bound_source_payload(
            context=context,
            runtime=runtime,
            operation=operation,
            payload=payload,
            assert_claim_active=assert_claim_active,
        ),
        get_total_count=get_license_limit_total_count
        if operation == "LICENSE_LIMIT"
        else get_participation_region_total_count,
    )
