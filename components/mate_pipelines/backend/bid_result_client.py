"""Mate Backend BID_RESULT internal API client and response contracts."""

import re

import requests

from mate_pipelines.backend.client import (
    BackendRemoteError,
    _build_json_headers,
    _request_backend_json,
    _unwrap_backend_response,
)
from mate_pipelines.nara.bid_notice_sources import BidNoticeBusinessType
from mate_pipelines.nara.bid_result_sources import (
    BidResultRequestKind,
    get_bid_result_source_config_by_operation,
)
from mate_pipelines.remote_errors import RemoteErrorType
from mate_pipelines.backend.range_ownership import range_owner_body


BID_RESULT_OPERATION = "BID_RESULT"
RECHECK_TARGET_LIMIT = 100
UNRESOLVED_TARGET_PAGE_LIMIT = 1000
SAFE_ERROR_CODE_PATTERN = re.compile(r"[A-Z0-9_.:-]{1,100}")
TARGET_PHASES = {"OPENING_RESULT", "FINAL_AWARD"}
TARGET_BINDINGS = {"NOTICE", "RESULT"}
TERMINAL_OPERATION_STATUSES = {"COMPLETED", "PARTIALLY_FAILED", "FAILED"}


class BackendBidResultError(BackendRemoteError):
    """BID_RESULT internal API contract or transport failure."""


def _contract_error(message: str) -> BackendBidResultError:
    return BackendBidResultError(
        message,
        error_type=RemoteErrorType.CONTRACT_ERROR,
        retryable=False,
    )


def _positive_int(payload: dict[str, object], field_name: str) -> int:
    value = payload.get(field_name)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise _contract_error(f"Backend BID_RESULT {field_name} must be positive")
    return value


def _non_negative_int(payload: dict[str, object], field_name: str) -> int:
    value = payload.get(field_name)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise _contract_error(f"Backend BID_RESULT {field_name} must be non-negative")
    return value


def _non_empty_string(payload: dict[str, object], field_name: str) -> str:
    value = payload.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise _contract_error(f"Backend BID_RESULT {field_name} must be non-empty")
    return value.strip()


def _required_bool(payload: dict[str, object], field_name: str) -> bool:
    value = payload.get(field_name)
    if not isinstance(value, bool):
        raise _contract_error(f"Backend BID_RESULT {field_name} must be boolean")
    return value


def _request(
    method,
    endpoint_url: str,
    *,
    timeout_seconds: int,
    auth_token: str | None,
    **kwargs,
) -> dict[str, object]:
    response = _request_backend_json(
        method,
        endpoint_url,
        BackendBidResultError,
        timeout_seconds=timeout_seconds,
        headers=_build_json_headers(auth_token),
        **kwargs,
    )
    return _unwrap_backend_response(response, BackendBidResultError)


def _validate_operation_identity(
    payload: dict[str, object],
    collection_run_id: int,
) -> None:
    if _positive_int(payload, "collectionRunId") != collection_run_id:
        raise _contract_error("Backend BID_RESULT collectionRunId mismatch")
    if payload.get("operation") != BID_RESULT_OPERATION:
        raise _contract_error("Backend BID_RESULT operation mismatch")


def _validate_business_type(value: object) -> str:
    try:
        return BidNoticeBusinessType(value).value
    except (TypeError, ValueError):
        raise _contract_error("Backend BID_RESULT businessType is invalid") from None


def _source_config(source_operation: str):
    try:
        return get_bid_result_source_config_by_operation(source_operation)
    except ValueError:
        raise _contract_error("Backend BID_RESULT sourceOperation is invalid") from None


def create_bid_result_recheck_run(
    endpoint_url: str,
    *,
    collection_run_key: str,
    window_start: str,
    window_end: str,
    limit: int,
    timeout_seconds: int,
    auth_token: str | None,
) -> dict[str, object]:
    if not collection_run_key.strip() or len(collection_run_key) > 250:
        raise ValueError("collection_run_key must contain 1..250 characters")
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or not 1 <= limit <= RECHECK_TARGET_LIMIT
    ):
        raise ValueError("limit must be between 1 and 100")
    payload = _request(
        requests.post,
        endpoint_url,
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
        json={
            "collectionRunKey": collection_run_key,
            "windowStart": window_start,
            "windowEnd": window_end,
            "limit": limit,
        },
    )
    collection_run_id = _positive_int(payload, "collectionRunId")
    if payload.get("collectionRunKey") != collection_run_key:
        raise _contract_error("Backend BID_RESULT collectionRunKey mismatch")
    _validate_operation_identity(payload, collection_run_id)
    for field_name in ("runStatus", "operationStatus"):
        _non_empty_string(payload, field_name)
    selected_count = _non_negative_int(payload, "selectedTargetCount")
    selected_state_count = _non_negative_int(payload, "selectedRecheckStateCount")
    if selected_count > limit or selected_state_count < selected_count:
        raise _contract_error("Backend BID_RESULT selected target counts are invalid")
    targets = payload.get("targets")
    if not isinstance(targets, list) or len(targets) != selected_count:
        raise _contract_error("Backend BID_RESULT targets do not match selected count")
    duplicate = _required_bool(payload, "duplicate")

    validated_targets: list[dict[str, object]] = []
    target_ids: set[int] = set()
    request_keys: set[str] = set()
    for raw_target in targets:
        if not isinstance(raw_target, dict):
            raise _contract_error("Backend BID_RESULT target must be an object")
        target_id = _positive_int(raw_target, "targetId")
        request_key = _non_empty_string(raw_target, "requestKey")
        source_operation = _non_empty_string(raw_target, "sourceOperation")
        business_type = _validate_business_type(raw_target.get("businessType"))
        config = _source_config(source_operation)
        if config.business_type is not None and config.business_type.value != business_type:
            raise _contract_error("Backend BID_RESULT target source/business mismatch")
        if raw_target.get("phase") not in TARGET_PHASES:
            raise _contract_error("Backend BID_RESULT target phase is invalid")
        if target_id in target_ids or request_key in request_keys:
            raise _contract_error("Backend BID_RESULT targets contain duplicates")
        target_ids.add(target_id)
        request_keys.add(request_key)
        validated_targets.append(
            {
                "targetId": target_id,
                "bidNoticeId": _positive_int(raw_target, "bidNoticeId"),
                "bidNtceNo": _non_empty_string(raw_target, "bidNtceNo"),
                "bidNtceOrd": _non_empty_string(raw_target, "bidNtceOrd"),
                "businessType": business_type,
                "sourceOperation": source_operation,
                "phase": str(raw_target["phase"]),
                "baseOpenAt": raw_target.get("baseOpenAt"),
                "nextCheckAt": _non_empty_string(raw_target, "nextCheckAt"),
                "directRequestKey": request_key,
            }
        )
    return {**payload, "targets": validated_targets, "duplicate": duplicate}


def ingest_bid_result_source_payload(
    endpoint_url: str,
    *,
    request_payload: dict[str, object],
    timeout_seconds: int,
    auth_token: str | None,
) -> dict[str, object]:
    payload = _request(
        requests.post,
        endpoint_url,
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
        json=request_payload,
    )
    for field_name in ("sourcePayloadId", "processingJobId"):
        _positive_int(payload, field_name)
    if payload.get("requestKey") != request_payload.get("requestKey"):
        raise _contract_error("Backend BID_RESULT ingest requestKey mismatch")
    if _non_empty_string(payload, "status") not in {
        "RECEIVED",
        "PROCESSING",
        "RETRY_WAIT",
        "PROCESSED",
        "PARTIALLY_PROCESSED",
        "FAILED",
    }:
        raise _contract_error("Backend BID_RESULT ingest status is invalid")
    for field_name in (
        "receivedItemCount",
        "succeededItemCount",
        "failedItemCount",
        "excludedItemCount",
    ):
        _non_negative_int(payload, field_name)
    _required_bool(payload, "duplicate")
    return dict(payload)


def create_bid_result_detail_targets(
    endpoint_url: str,
    *,
    collection_run_id: int,
    timeout_seconds: int,
    auth_token: str | None,
    range_ownership: dict | None = None,
) -> dict[str, object]:
    """기존 상세 marker를 재사용하며 bound 요청에만 owner 본문을 추가한다."""
    owner = range_owner_body(range_ownership)
    payload = _request(
        requests.post,
        endpoint_url,
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
        **({"json": owner, "max_response_bytes": 8 * 1024 * 1024} if owner else {}),
    )
    _validate_operation_identity(payload, collection_run_id)
    _non_negative_int(payload, "selectedTargetCount")
    _required_bool(payload, "duplicate")
    return dict(payload)


def fetch_unresolved_bid_result_targets(
    endpoint_url: str,
    *,
    collection_run_id: int,
    after_target_id: int | None,
    limit: int,
    timeout_seconds: int,
    auth_token: str | None,
) -> dict[str, object]:
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or not 1 <= limit <= UNRESOLVED_TARGET_PAGE_LIMIT
    ):
        raise ValueError("limit must be between 1 and 1000")
    params: dict[str, object] = {"limit": limit}
    if after_target_id is not None:
        if (
            isinstance(after_target_id, bool)
            or not isinstance(after_target_id, int)
            or after_target_id < 1
        ):
            raise ValueError("after_target_id must be positive")
        params["afterTargetId"] = after_target_id
    payload = _request(
        requests.get,
        endpoint_url,
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
        params=params,
    )
    _validate_operation_identity(payload, collection_run_id)
    targets = payload.get("targets")
    if not isinstance(targets, list) or len(targets) > limit:
        raise _contract_error("Backend BID_RESULT unresolved targets are invalid")
    has_next = _required_bool(payload, "hasNext")
    next_cursor = payload.get("nextAfterTargetId")
    if next_cursor is not None and (
        isinstance(next_cursor, bool) or not isinstance(next_cursor, int) or next_cursor < 1
    ):
        raise _contract_error("Backend BID_RESULT next cursor is invalid")
    if has_next and (not targets or next_cursor is None):
        raise _contract_error("Backend BID_RESULT keyset continuation is missing")
    if not has_next and next_cursor is not None:
        raise _contract_error("Backend BID_RESULT terminal keyset cursor must be null")

    validated: list[dict[str, object]] = []
    previous_id = after_target_id or 0
    for raw_target in targets:
        if not isinstance(raw_target, dict):
            raise _contract_error("Backend BID_RESULT unresolved target must be an object")
        target_id = _positive_int(raw_target, "targetId")
        if target_id <= previous_id:
            raise _contract_error("Backend BID_RESULT target keyset order is invalid")
        previous_id = target_id
        binding = raw_target.get("targetBinding")
        if binding not in TARGET_BINDINGS:
            raise _contract_error("Backend BID_RESULT targetBinding is invalid")
        source_operation = _non_empty_string(raw_target, "sourceOperation")
        business_type = _validate_business_type(raw_target.get("businessType"))
        config = _source_config(source_operation)
        expected_kind = (
            BidResultRequestKind.BID_NOTICE
            if binding == "NOTICE"
            else BidResultRequestKind.RESULT_EXECUTION
        )
        if expected_kind not in config.request_kinds:
            raise _contract_error("Backend BID_RESULT target binding/source mismatch")
        if config.business_type is not None and config.business_type.value != business_type:
            raise _contract_error("Backend BID_RESULT target source/business mismatch")
        bid_result_id = raw_target.get("bidResultId")
        bid_clsfc_no = raw_target.get("bidClsfcNo")
        rbid_no = raw_target.get("rbidNo")
        if binding == "RESULT":
            if isinstance(bid_result_id, bool) or not isinstance(bid_result_id, int) or bid_result_id < 1:
                raise _contract_error("Backend RESULT target bidResultId is required")
            if not isinstance(bid_clsfc_no, str) or not bid_clsfc_no.strip():
                raise _contract_error("Backend RESULT target bidClsfcNo is required")
            if not isinstance(rbid_no, str) or not rbid_no.strip():
                raise _contract_error("Backend RESULT target rbidNo is required")
        elif any(value is not None for value in (bid_result_id, bid_clsfc_no, rbid_no)):
            raise _contract_error("Backend NOTICE target result identity must be null")
        validated.append(
            {
                "targetId": target_id,
                "targetBinding": str(binding),
                "sourceOperation": source_operation,
                "businessType": business_type,
                "bidNoticeId": _positive_int(raw_target, "bidNoticeId"),
                "bidNtceNo": _non_empty_string(raw_target, "bidNtceNo"),
                "bidNtceOrd": _non_empty_string(raw_target, "bidNtceOrd"),
                "bidResultId": bid_result_id,
                "bidClsfcNo": bid_clsfc_no,
                "rbidNo": rbid_no,
                "directRequestKey": _non_empty_string(raw_target, "directRequestKey"),
            }
        )
    return {**payload, "targets": validated}


def report_bid_result_target_failure(
    endpoint_url: str,
    *,
    request_payload: dict[str, object],
    target_id: int,
    collection_run_id: int,
    timeout_seconds: int,
    auth_token: str | None,
) -> dict[str, object]:
    error_code = request_payload.get("errorCode")
    if not isinstance(error_code, str) or SAFE_ERROR_CODE_PATTERN.fullmatch(error_code) is None:
        raise ValueError("errorCode does not satisfy the Backend contract")
    payload = _request(
        requests.post,
        endpoint_url,
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
        json=request_payload,
    )
    _validate_operation_identity(payload, collection_run_id)
    if _positive_int(payload, "targetId") != target_id:
        raise _contract_error("Backend BID_RESULT target failure id mismatch")
    if payload.get("outcome") != "EXTERNAL_FAILED":
        raise _contract_error("Backend BID_RESULT target failure outcome is invalid")
    _positive_int(payload, "failureEventId")
    _required_bool(payload, "duplicate")
    return dict(payload)


def fetch_bid_result_readiness(
    endpoint_url: str,
    *,
    collection_run_id: int,
    timeout_seconds: int,
    auth_token: str | None,
) -> dict[str, object]:
    payload = _request(
        requests.get,
        endpoint_url,
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
    )
    _validate_operation_identity(payload, collection_run_id)
    for field_name in (
        "sourcePayloadCount",
        "pendingPayloadCount",
        "processedPayloadCount",
        "partiallyProcessedPayloadCount",
        "failedPayloadCount",
        "itemCount",
        "failedItemCount",
    ):
        _non_negative_int(payload, field_name)
    if int(payload["sourcePayloadCount"]) != sum(
        int(payload[field_name])
        for field_name in (
            "pendingPayloadCount",
            "processedPayloadCount",
            "partiallyProcessedPayloadCount",
            "failedPayloadCount",
        )
    ):
        raise _contract_error("Backend BID_RESULT payload counts mismatch")
    if int(payload["failedItemCount"]) > int(payload["itemCount"]):
        raise _contract_error("Backend BID_RESULT item counts mismatch")
    ready = _required_bool(payload, "readyToComplete")
    stage = payload.get("bidResultStage")
    if not isinstance(stage, dict):
        raise _contract_error("Backend BID_RESULT bidResultStage is required")
    validated_stage = _validate_bid_result_stage(stage)
    if ready and (
        not validated_stage["detailTargetsFinalized"]
        or _stage_pending_count(validated_stage) > 0
        or int(payload["pendingPayloadCount"]) > 0
    ):
        raise _contract_error("Backend BID_RESULT readiness is inconsistent")
    return {**payload, "bidResultStage": validated_stage}


def _validate_bid_result_stage(stage: dict[str, object]) -> dict[str, object]:
    ready_to_finalize = _required_bool(stage, "readyToFinalizeDetailTargets")
    detail_finalized = _required_bool(stage, "detailTargetsFinalized")
    selected_detail = stage.get("selectedDetailTargetCount")
    if selected_detail is not None and (
        isinstance(selected_detail, bool)
        or not isinstance(selected_detail, int)
        or selected_detail < 0
    ):
        raise _contract_error("Backend BID_RESULT selectedDetailTargetCount is invalid")
    if detail_finalized and selected_detail is None:
        raise _contract_error("Backend BID_RESULT finalized detail count is missing")
    phases = {
        name: _validate_phase_summary(stage.get(name), name)
        for name in ("summary", "detail")
    }
    if ready_to_finalize and (
        detail_finalized
        or phases["summary"]["targets"]["pendingTargetCount"] > 0
        or phases["summary"]["payloads"]["pendingPayloadCount"] > 0
    ):
        raise _contract_error("Backend BID_RESULT summary stage is inconsistent")
    return {
        "readyToFinalizeDetailTargets": ready_to_finalize,
        "detailTargetsFinalized": detail_finalized,
        "selectedDetailTargetCount": selected_detail,
        **phases,
    }


def _validate_phase_summary(value: object, name: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise _contract_error(f"Backend BID_RESULT {name} phase is required")
    targets = value.get("targets")
    payloads = value.get("payloads")
    if not isinstance(targets, dict) or not isinstance(payloads, dict):
        raise _contract_error(f"Backend BID_RESULT {name} phase summaries are required")
    target_fields = (
        "selectedTargetCount",
        "pendingTargetCount",
        "sourcePayloadReceivedTargetCount",
        "noDataTargetCount",
        "externalCallFailedTargetCount",
        "noticeDeletedTargetCount",
    )
    payload_fields = (
        "sourcePayloadCount",
        "pendingPayloadCount",
        "processedPayloadCount",
        "partiallyProcessedPayloadCount",
        "failedPayloadCount",
    )
    validated_targets = {field: _non_negative_int(targets, field) for field in target_fields}
    terminal_targets = sum(
        validated_targets[field]
        for field in (
            "sourcePayloadReceivedTargetCount",
            "noDataTargetCount",
            "externalCallFailedTargetCount",
            "noticeDeletedTargetCount",
        )
    )
    if validated_targets["selectedTargetCount"] != (
        validated_targets["pendingTargetCount"] + terminal_targets
    ):
        raise _contract_error(f"Backend BID_RESULT {name} target counts mismatch")
    validated_payloads = {field: _non_negative_int(payloads, field) for field in payload_fields}
    if validated_payloads["sourcePayloadCount"] != sum(
        validated_payloads[field]
        for field in (
            "pendingPayloadCount",
            "processedPayloadCount",
            "partiallyProcessedPayloadCount",
            "failedPayloadCount",
        )
    ):
        raise _contract_error(f"Backend BID_RESULT {name} payload counts mismatch")
    return {"targets": validated_targets, "payloads": validated_payloads}


def _stage_pending_count(stage: dict[str, object]) -> int:
    return sum(
        int(stage[name][summary][field])
        for name in ("summary", "detail")
        for summary, field in (
            ("targets", "pendingTargetCount"),
            ("payloads", "pendingPayloadCount"),
        )
    )


def validate_bid_result_complete(
    payload: dict[str, object],
    *,
    collection_run_id: int,
) -> dict[str, object]:
    _validate_operation_identity(payload, collection_run_id)
    if payload.get("operationStatus") not in TERMINAL_OPERATION_STATUSES:
        raise _contract_error("Backend BID_RESULT complete status is invalid")
    summary = payload.get("bidResultSummary")
    if not isinstance(summary, dict):
        raise _contract_error("Backend BID_RESULT complete summary is required")
    for field_name in (
        "selectedDetailTargetCount",
        "sourcePayloadCount",
        "processedPayloadCount",
        "partiallyProcessedPayloadCount",
        "failedPayloadCount",
        "itemCount",
        "failedItemCount",
    ):
        _non_negative_int(summary, field_name)
    if int(summary["sourcePayloadCount"]) != sum(
        int(summary[field_name])
        for field_name in (
            "processedPayloadCount",
            "partiallyProcessedPayloadCount",
            "failedPayloadCount",
        )
    ):
        raise _contract_error("Backend BID_RESULT complete payload counts mismatch")
    if int(summary["failedItemCount"]) > int(summary["itemCount"]):
        raise _contract_error("Backend BID_RESULT complete item counts mismatch")

    validated_target_summaries: dict[str, dict[str, int]] = {}
    for phase_name in ("summaryTargets", "detailTargets"):
        target_summary = summary.get(phase_name)
        if not isinstance(target_summary, dict):
            raise _contract_error(f"Backend BID_RESULT {phase_name} is required")
        validated_target_summaries[phase_name] = _validate_phase_summary(
            {
                "targets": target_summary,
                "payloads": {
                    "sourcePayloadCount": 0,
                    "pendingPayloadCount": 0,
                    "processedPayloadCount": 0,
                    "partiallyProcessedPayloadCount": 0,
                    "failedPayloadCount": 0,
                },
            },
                phase_name,
            )["targets"]
    if any(
        target_summary["pendingTargetCount"] > 0
        for target_summary in validated_target_summaries.values()
    ):
        raise _contract_error(
            "Backend BID_RESULT complete contains pending targets"
        )
    if int(summary["selectedDetailTargetCount"]) != validated_target_summaries[
        "detailTargets"
    ]["selectedTargetCount"]:
        raise _contract_error("Backend BID_RESULT complete detail target count mismatch")

    if payload["operationStatus"] == "COMPLETED" and any(
        count > 0
        for count in (
            int(summary["partiallyProcessedPayloadCount"]),
            int(summary["failedPayloadCount"]),
            int(summary["failedItemCount"]),
            validated_target_summaries["summaryTargets"][
                "externalCallFailedTargetCount"
            ],
            validated_target_summaries["detailTargets"][
                "externalCallFailedTargetCount"
            ],
        )
    ):
        raise _contract_error("Backend BID_RESULT COMPLETED contains failure evidence")
    return dict(payload)
