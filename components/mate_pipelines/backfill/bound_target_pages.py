"""기존 대상별 원문 envelope를 그대로 보존하며 범위 owner를 붙여 접수한다."""

from collections.abc import Callable

from mate_pipelines.backend.client import post_source_payload_to_backend
from mate_pipelines.backend.purchase_item_client import post_purchase_item_source_payload
from mate_pipelines.backend.bid_result_client import ingest_bid_result_source_payload
from mate_pipelines.backfill.bound_contract import BoundContext, require
from mate_pipelines.backfill.bound_detail_client import stage_identity
from mate_pipelines.backfill.page_runtime import BackfillRuntime
from mate_pipelines.bid_notice_enrichment.page_lifecycle import sync_paginated_page
from mate_pipelines.nara.license_limit_payloads import LICENSE_LIMIT_ENDPOINT_PATH
from mate_pipelines.nara.participation_region_payloads import PARTICIPATION_REGION_ENDPOINT_PATH
from mate_pipelines.nara.base_amount_payloads import BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH
from mate_pipelines.nara.purchase_item_payloads import PURCHASE_ITEM_SOURCE_PAYLOAD_ENDPOINT_PATH


ENDPOINTS = {
    "LICENSE_LIMIT": LICENSE_LIMIT_ENDPOINT_PATH,
    "PARTICIPATION_REGION": PARTICIPATION_REGION_ENDPOINT_PATH,
    "BASE_AMOUNT": BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH,
    "PURCHASE_ITEM": PURCHASE_ITEM_SOURCE_PAYLOAD_ENDPOINT_PATH,
    "BID_RESULT": "/internal/v1/nara/bid-result-source-payloads",
}


def post_bound_source_payload(*, context: BoundContext, runtime: BackfillRuntime, operation: str,
                              payload: dict, assert_claim_active: Callable[[], None]) -> dict:
    """검산된 기존 envelope의 run·단계를 보존하며 raw ingest 전용 세 필드 owner만 덧붙인다."""
    identity = stage_identity(context, operation)
    require(operation in ENDPOINTS and type(payload) is dict)
    require(payload.get("collectionRunId", identity["runId"]) == identity["runId"]
            and type(payload.get("collectionRunId", identity["runId"])) is int
            and payload.get("collectionOperation", operation) == operation)
    require(type(payload.get("requestKey")) is str and bool(payload["requestKey"].strip()))
    owner = {"attemptId": context.attempt_id, "claimKey": identity["claimKey"], "generation": identity["generation"]}
    require("rangeOwnership" not in payload or payload["rangeOwnership"] == owner)
    body = {**payload, "collectionRunId": identity["runId"], "collectionOperation": operation, "rangeOwnership": owner}
    assert_claim_active()
    client = {"PURCHASE_ITEM": post_purchase_item_source_payload, "BID_RESULT": ingest_bid_result_source_payload}.get(
        operation, post_source_payload_to_backend)
    return client(endpoint_url=runtime.backend_url(ENDPOINTS[operation]), request_payload=body,
        timeout_seconds=10, auth_token=runtime.auth_token)


def sync_bound_target_page(*, context: BoundContext, runtime: BackfillRuntime, operation: str, page_no: int,
                           collect_source_payload: Callable[[], dict], get_total_count: Callable[[dict], int],
                           assert_claim_active: Callable[[], None]) -> dict:
    """기존 구매·기초금액/A·결과 collector의 원문을 접수한 뒤에만 페이지 건수를 읽는다.

    대상 snapshot·nextCheckAt·결과 marker는 호출자가 기존 typed 계약으로 제공한다.
    이 경계는 새 대상이나 공개 여부를 만들지 않고 raw JSON을 XCom에 반환하지 않는다.
    """
    stage_identity(context, operation)
    require(operation in {"BASE_AMOUNT", "PURCHASE_ITEM", "BID_RESULT"})
    require(type(page_no) is int and 1 <= page_no <= 10000)
    original = {}

    def collect(_plan):
        """기존 envelope를 보관하고 공통 페이지 처리에는 원문 JSON 참조만 제공한다."""
        assert_claim_active()
        payload = collect_source_payload()
        require(type(payload) is dict)
        raw = payload.get("payload" if operation == "BASE_AMOUNT" else "payloadJson")
        require(type(raw) is dict)
        original.update(payload)
        return {"payloadJson": raw}

    def deliver(_page):
        """공통 페이지용 임시 표현이 아니라 원래 typed envelope를 Backend에 접수한다."""
        return post_bound_source_payload(context=context, runtime=runtime, operation=operation,
            payload=original, assert_claim_active=assert_claim_active)

    return sync_paginated_page({"pageNo": page_no}, collect_source_payload=collect,
        deliver_source_payload=deliver, get_total_count=get_total_count)
