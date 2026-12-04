"""상세 포함 범위 실행의 단계 완료·실패만 최초 owner로 전송한다."""

import requests

from mate_pipelines.backend.client import (
    COLLECTION_RUN_STATUSES,
    TERMINAL_OPERATION_STATUSES,
    BackendCollectionRunError,
    _build_json_headers,
    _request_backend_json,
    _validate_collection_operation_readiness,
)
from mate_pipelines.backfill.bound_client import _data, _endpoint
from mate_pipelines.backfill.bound_contract import BoundContext, fields, number, require, validate_context


def stage_identity(context: BoundContext, operation: str) -> dict:
    """서버가 고정한 상세 프로필의 단계만 동일 run·claim·generation으로 요청한다."""
    validate_context(context)
    require(context.collection_profile == "LIST_WITH_DETAILS" and context.claim is not None
            and type(operation) is str and operation in context.expected_operations)
    return {"requestId": context.request_id, "targetId": context.target_id,
            "runId": context.claim.run_id, "claimKey": context.claim_key(), "generation": context.claim.generation}


def _validate_result(data: object, context: BoundContext, operation: str, failure: bool) -> dict:
    """기존 단계 응답을 검산하며 PARTIALLY_FAILED 같은 종료를 수집 성공으로 올리지 않는다."""
    common = "collectionRunId runStatus operation operationStatus duplicate"
    names = "skippedOperations abortedOperations" if failure else (
        "totalNoticeCount hasRowsCount noRowsCount failedCount targetSummary bidResultSummary coverage")
    data = fields(data, common + " " + names)
    require(context.claim is not None and number(data["collectionRunId"]) == context.claim.run_id
            and data["operation"] == operation and data["runStatus"] in COLLECTION_RUN_STATUSES
            and data["operationStatus"] in TERMINAL_OPERATION_STATUSES and type(data["duplicate"]) is bool)
    if failure:
        for name in ("skippedOperations", "abortedOperations"):
            values = data[name]
            require(
                type(values) is list
                and all(type(value) is str and value in context.expected_operations for value in values)
            )
            require(len(values) == len(set(values)))
        require(not set(data["skippedOperations"]).intersection(data["abortedOperations"]))
    else:
        for name in ("totalNoticeCount", "hasRowsCount", "noRowsCount", "failedCount"):
            require(type(data[name]) is int and 0 <= data[name] <= 2**31 - 1)
        for name in ("targetSummary", "bidResultSummary", "coverage"):
            require(data[name] is None or type(data[name]) is dict)
    return data


def _post_stage(base_url: str, *, context: BoundContext, operation: str, failure: bool,
                auth_token: str | None, extra: dict) -> dict:
    """응답 유실에도 owner를 바꾸지 않으며 자동 재전송 없이 제한된 HTTP 결과만 반환한다."""
    body = {**stage_identity(context, operation), **extra}
    suffix = "failures" if failure else "completions"
    response = _request_backend_json(requests.post, _endpoint(base_url, context, f"operations/{operation}/{suffix}"),
        BackendCollectionRunError, timeout_seconds=10, max_response_bytes=8 * 1024 * 1024,
        expected_success_status=200, headers=_build_json_headers(auth_token), json=body)
    return _validate_result(_data(response), context, operation, failure)


def complete_bound_operation(base_url: str, *, context: BoundContext, operation: str,
                             auth_token: str | None = None) -> dict:
    """기존 readiness 뒤의 단계 완료만 요청하고 전체 attempt 종료와 구별한다."""
    return _post_stage(base_url, context=context, operation=operation, failure=False, auth_token=auth_token, extra={})


def fail_bound_operation(base_url: str, *, context: BoundContext, operation: str,
                         auth_token: str | None = None, error_code: str = "BOUND_DETAIL_COLLECTION_FAILED") -> dict:
    """원천 예외·URL·원문 대신 고정 오류 사유로 해당 단계의 실패를 통지한다."""
    require(error_code in {"BOUND_DETAIL_COLLECTION_FAILED", "BOUND_DETAIL_EVIDENCE_UNCONFIRMED",
                          "REGION_CHANGED_SCOPE_UNSUPPORTED"})
    return _post_stage(base_url, context=context, operation=operation, failure=True, auth_token=auth_token,
        extra={"errorCode": error_code, "errorMessage": "Bound detail collection did not complete"})


def fetch_bound_operation_readiness(base_url: str, *, context: BoundContext, operation: str,
                                    auth_token: str | None = None) -> dict:
    """같은 run 단계의 기존 readiness를 유한 크기로 읽으며 공고별 접수 증명으로 과장하지 않는다."""
    stage_identity(context, operation)
    endpoint = (f"{base_url.rstrip('/')}/internal/v1/nara/collection-runs/{context.claim.run_id}"
                f"/operations/{operation}/readiness")
    response = _request_backend_json(requests.get, endpoint, BackendCollectionRunError,
        timeout_seconds=10, max_response_bytes=8 * 1024 * 1024, expected_success_status=200,
        headers=_build_json_headers(auth_token))
    return _validate_collection_operation_readiness(_data(response), context.claim.run_id, operation,
        allow_empty_initial_summary=operation == "BASE_AMOUNT")
