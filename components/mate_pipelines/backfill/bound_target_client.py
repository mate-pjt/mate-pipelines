"""기존 대상 snapshot과 실패 client를 같은 범위 owner로 호출한다."""

from datetime import UTC, datetime

from mate_pipelines.backend import base_amount_client, bid_result_client, purchase_item_client
from mate_pipelines.backfill.bound_contract import number, require
from mate_pipelines.backfill.bound_detail_client import stage_identity


def target_owner(context, operation):
    """최초 claim의 검산된 세 필드만 기존 typed writer의 nested owner로 옮긴다."""
    identity = stage_identity(context, operation)
    return {"attemptId": context.attempt_id, "claimKey": identity["claimKey"], "generation": identity["generation"]}


def create_bound_target_snapshot(*, context, runtime, operation):
    """구매 또는 결과의 기존 marker를 생성하며 새 run이나 자동 재확인 대상은 만들지 않는다."""
    require(operation in {"PURCHASE_ITEM", "BID_RESULT"})
    client, suffix = (
        (purchase_item_client.create_purchase_item_target_snapshot, "targets")
        if operation == "PURCHASE_ITEM"
        else (bid_result_client.create_bid_result_detail_targets, "detail-targets")
    )
    return client(
        runtime.backend_url(
            f"/internal/v1/nara/collection-runs/{context.claim.run_id}/operations/{operation}/{suffix}"
        ),
        collection_run_id=context.claim.run_id,
        timeout_seconds=10,
        auth_token=runtime.auth_token,
        range_ownership=target_owner(context, operation),
    )


def fetch_bound_purchase_targets(*, context, runtime):
    """기존 unresolved 구매 target만 읽고 응답의 선택·접수 의미를 유지한다."""
    stage_identity(context, "PURCHASE_ITEM")
    return purchase_item_client.fetch_unresolved_purchase_item_targets(runtime.backend_url(
        f"/internal/v1/nara/collection-runs/{context.claim.run_id}/operations/PURCHASE_ITEM/unresolved-targets"),
        collection_run_id=context.claim.run_id, limit=1000, timeout_seconds=10, auth_token=runtime.auth_token)


def fetch_bound_result_targets(*, context, runtime, after_target_id=None):
    """기존 결과 target cursor와 NOTICE/RESULT binding을 typed client 그대로 읽는다."""
    stage_identity(context, "BID_RESULT")
    return bid_result_client.fetch_unresolved_bid_result_targets(runtime.backend_url(
        f"/internal/v1/nara/collection-runs/{context.claim.run_id}/operations/BID_RESULT/unresolved-targets"),
        collection_run_id=context.claim.run_id, after_target_id=after_target_id, limit=1000,
        timeout_seconds=10, auth_token=runtime.auth_token)


def fetch_bound_result_readiness(*, context, runtime):
    """결과 전용 summary/detail marker와 target 처리 상태를 기존 typed validator로 읽는다."""
    stage_identity(context, "BID_RESULT")
    return bid_result_client.fetch_bid_result_readiness(runtime.backend_url(
        f"/internal/v1/nara/collection-runs/{context.claim.run_id}/operations/BID_RESULT/readiness"),
        collection_run_id=context.claim.run_id, timeout_seconds=10, auth_token=runtime.auth_token)


def report_bound_target_failure(*, context, runtime, operation, target, failed_page_no=1,
                                error_type="UNKNOWN_REMOTE_ERROR", retryable=False):
    """최종 원천 실패만 개별 target에 고정 사유로 남기며 Backend 전달 불명은 호출자가 별도로 다룬다."""
    owner = target_owner(context, operation)
    number(failed_page_no, 10000)
    code, message = "BOUND_DETAIL_SOURCE_FAILED", "Bound detail source collection failed"
    if operation == "BASE_AMOUNT":
        require(target["selectionOrigin"] == "INITIAL" and target["nextCheckAt"] is None)
        return base_amount_client.report_base_amount_automatic_collection_failure(
            runtime.backend_url("/internal/v1/nara/bid-notices/base-amount-collection-failures"),
            request_key=target["requestKey"],
            collection_run_id=context.claim.run_id,
            bid_notice_id=target["bidNoticeId"],
            business_type=target["businessType"],
            target_type=target["sourceOperation"],
            next_check_at=None,
            error_code=code,
            error_message=message,
            timeout_seconds=10,
            auth_token=runtime.auth_token,
            range_ownership=owner,
        )
    failed_at = datetime.now(UTC).isoformat()
    if operation == "PURCHASE_ITEM":
        return purchase_item_client.report_purchase_item_collection_failure(runtime.backend_url(
            "/internal/v1/nara/bid-notice-purchase-items/collection-failures"),
            collection_run_id=context.claim.run_id, collection_target_id=target["targetId"],
            direct_request_key=target["directRequestKey"], error_code=code, error_message=message,
            failed_at=failed_at, timeout_seconds=10, auth_token=runtime.auth_token, range_ownership=owner)
    require(operation == "BID_RESULT")
    return bid_result_client.report_bid_result_target_failure(runtime.backend_url(
        f"/internal/v1/nara/bid-result-targets/{target['targetId']}/failures"), target_id=target["targetId"],
        collection_run_id=context.claim.run_id, timeout_seconds=10, auth_token=runtime.auth_token,
        request_payload={"collectionRunId": context.claim.run_id, "sourceOperation": target["sourceOperation"],
            "businessType": target["businessType"], "directRequestKey": target["directRequestKey"],
            "failedPageNo": failed_page_no, "errorType": error_type, "errorCode": code,
            "retryable": retryable, "failedAt": failed_at, "rangeOwnership": owner})
