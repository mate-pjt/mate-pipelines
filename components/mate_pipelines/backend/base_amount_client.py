import re
from uuid import UUID

import requests

from mate_pipelines.backend.client import (
    BackendRemoteError,
    _build_json_headers,
    _request_backend_json,
    _unwrap_backend_response,
    complete_collection_operation,
)
from mate_pipelines.remote_errors import RemoteErrorType
from mate_pipelines.backend.range_ownership import range_owner_body


BASE_AMOUNT_TARGET_TYPES = {"BASE_AMOUNT", "A_VALUE"}
BASE_AMOUNT_BUSINESS_TYPES = {"CONSTRUCTION", "GOODS", "SERVICE"}
SAFE_ERROR_CODE_PATTERN = re.compile(r"[A-Z][A-Z0-9_.-]{0,99}")


class BackendManualCollectionError(BackendRemoteError):
    pass


class BackendBaseAmountRecheckError(BackendRemoteError):
    pass


class BackendBaseAmountCollectionError(BackendRemoteError):
    pass


def _positive_int(
    payload: dict[str, object],
    field_name: str,
    error_class: type[BackendRemoteError],
) -> int:
    value = payload.get(field_name)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise error_class(
            f"Backend {field_name} must be a positive integer",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    return value


def _non_negative_int(
    payload: dict[str, object],
    field_name: str,
    error_class: type[BackendRemoteError],
) -> int:
    value = payload.get(field_name)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise error_class(
            f"Backend {field_name} must be a non-negative integer",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    return value


def _non_empty_string(
    payload: dict[str, object],
    field_name: str,
    error_class: type[BackendRemoteError],
) -> str:
    value = payload.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise error_class(
            f"Backend {field_name} must be a non-empty string",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    return value


def _business_type(
    payload: dict[str, object],
    field_name: str,
    error_class: type[BackendRemoteError],
) -> str:
    """Backend 응답의 업무 유형을 transport 계약 enum으로 엄격히 검증한다."""

    value = _non_empty_string(payload, field_name, error_class)
    if value not in BASE_AMOUNT_BUSINESS_TYPES:
        raise error_class(
            f"Backend {field_name} must be CONSTRUCTION, GOODS, or SERVICE",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    return value


def _validate_business_target_combination(
    business_type: str,
    target_type: object,
    error_class: type[BackendRemoteError],
    *,
    context: str,
) -> str:
    """Backend가 허용한 업무 유형과 targetType 조합만 실행 경계로 통과시킨다."""

    if target_type not in BASE_AMOUNT_TARGET_TYPES:
        raise error_class(
            f"Backend {context} targetType must be BASE_AMOUNT or A_VALUE",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if target_type == "A_VALUE" and business_type != "CONSTRUCTION":
        raise error_class(
            f"Backend {context} A_VALUE target must be CONSTRUCTION",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    return str(target_type)


def _validate_safe_failure(
    *,
    request_key: str,
    collection_run_id: int,
    bid_notice_id: int,
    business_type: str,
    target_type: str,
    error_code: str,
    error_message: str,
) -> None:
    """외부 실패 보고 식별자와 업무·target 조합을 전송 전에 검증한다."""

    if not request_key.strip():
        raise ValueError("request_key must be a non-empty string")
    for field_name, field_value in (
        ("collection_run_id", collection_run_id),
        ("bid_notice_id", bid_notice_id),
    ):
        if (
            isinstance(field_value, bool)
            or not isinstance(field_value, int)
            or field_value < 1
        ):
            raise ValueError(f"{field_name} must be a positive integer")
    if business_type not in BASE_AMOUNT_BUSINESS_TYPES:
        raise ValueError(
            "business_type must be CONSTRUCTION, GOODS, or SERVICE"
        )
    if target_type not in BASE_AMOUNT_TARGET_TYPES or (
        target_type == "A_VALUE" and business_type != "CONSTRUCTION"
    ):
        raise ValueError(
            "target_type must be BASE_AMOUNT for every business or "
            "A_VALUE for CONSTRUCTION"
        )
    if SAFE_ERROR_CODE_PATTERN.fullmatch(error_code) is None:
        raise ValueError("error_code does not satisfy the Backend safety contract")
    if not error_message.strip() or len(error_message) > 1000:
        raise ValueError("error_message must contain between 1 and 1000 characters")


def _validate_collection_failure_response(
    payload: dict[str, object],
    *,
    request_key: str,
    error_class: type[BackendRemoteError],
    context: str,
) -> dict[str, object]:
    if payload.get("requestKey") != request_key:
        raise error_class(
            f"Backend {context} failure response requestKey mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if not isinstance(payload.get("duplicate"), bool):
        raise error_class(
            f"Backend {context} failure response duplicate must be a boolean",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    _non_empty_string(payload, "technicalStatus", error_class)
    _non_negative_int(payload, "consecutiveFailureCount", error_class)
    for field_name in ("technicalRetryAt", "needsReviewAt"):
        field_value = payload.get(field_name)
        if field_value is not None and (
            not isinstance(field_value, str) or not field_value.strip()
        ):
            raise error_class(
                f"Backend {context} failure {field_name} must be null or a string",
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
    return dict(payload)


def create_base_amount_recheck_run(
    endpoint_url: str,
    *,
    collection_run_key: str,
    window_start: str,
    window_end: str,
    limit: int,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    """자동 recheck snapshot을 멱등 생성하고 target 업무 계약을 검증한다."""

    normalized_key = collection_run_key.strip()
    if not normalized_key:
        raise ValueError("collection_run_key must be a non-empty string")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")

    response_payload = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendBaseAmountRecheckError,
        timeout_seconds=timeout_seconds,
        json={
            "collectionRunKey": normalized_key,
            "windowStart": window_start,
            "windowEnd": window_end,
            "limit": limit,
        },
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(
        response_payload,
        BackendBaseAmountRecheckError,
    )

    if payload.get("collectionRunKey") != normalized_key:
        raise BackendBaseAmountRecheckError(
            "Backend recheck response collectionRunKey mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    selected_target_count = payload.get("selectedTargetCount")
    if (
        isinstance(selected_target_count, bool)
        or not isinstance(selected_target_count, int)
        or not 0 <= selected_target_count <= limit
    ):
        raise BackendBaseAmountRecheckError(
            "Backend recheck selectedTargetCount is invalid",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    targets = payload.get("targets")
    if not isinstance(targets, list) or len(targets) != selected_target_count:
        raise BackendBaseAmountRecheckError(
            "Backend recheck targets do not match selectedTargetCount",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    duplicate = payload.get("duplicate")
    if not isinstance(duplicate, bool):
        raise BackendBaseAmountRecheckError(
            "Backend recheck duplicate must be a boolean",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    if selected_target_count == 0:
        if duplicate:
            raise BackendBaseAmountRecheckError(
                "Backend empty recheck response cannot be duplicate",
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
        if any(
            payload.get(field_name) is not None
            for field_name in ("collectionRunId", "runStatus", "operationStatus")
        ):
            raise BackendBaseAmountRecheckError(
                "Backend empty recheck response must not contain Run state",
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
        return {
            "collectionRunId": None,
            "collectionRunKey": normalized_key,
            "runStatus": None,
            "operationStatus": None,
            "selectedTargetCount": 0,
            "targets": [],
            "duplicate": False,
        }

    collection_run_id = _positive_int(
        payload,
        "collectionRunId",
        BackendBaseAmountRecheckError,
    )
    run_status = _non_empty_string(
        payload,
        "runStatus",
        BackendBaseAmountRecheckError,
    )
    operation_status = _non_empty_string(
        payload,
        "operationStatus",
        BackendBaseAmountRecheckError,
    )

    validated_targets: list[dict[str, object]] = []
    target_identities: set[tuple[int, str]] = set()
    request_keys: set[str] = set()
    for target in targets:
        if not isinstance(target, dict):
            raise BackendBaseAmountRecheckError(
                "Backend recheck target must be a JSON object",
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
        bid_notice_id = _positive_int(
            target,
            "bidNoticeId",
            BackendBaseAmountRecheckError,
        )
        bid_ntce_no = _non_empty_string(
            target,
            "bidNtceNo",
            BackendBaseAmountRecheckError,
        )
        bid_ntce_ord = _non_empty_string(
            target,
            "bidNtceOrd",
            BackendBaseAmountRecheckError,
        )
        next_check_at = _non_empty_string(
            target,
            "nextCheckAt",
            BackendBaseAmountRecheckError,
        )
        request_key = _non_empty_string(
            target,
            "requestKey",
            BackendBaseAmountRecheckError,
        )
        business_type = _business_type(
            target,
            "businessType",
            BackendBaseAmountRecheckError,
        )
        target_type = _validate_business_target_combination(
            business_type,
            target.get("targetType"),
            BackendBaseAmountRecheckError,
            context="recheck",
        )
        identity = (bid_notice_id, str(target_type))
        if identity in target_identities or request_key in request_keys:
            raise BackendBaseAmountRecheckError(
                "Backend recheck targets must have unique identities and requestKeys",
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
        target_identities.add(identity)
        request_keys.add(request_key)
        validated_targets.append(
            {
                "bidNoticeId": bid_notice_id,
                "bidNtceNo": bid_ntce_no,
                "bidNtceOrd": bid_ntce_ord,
                "targetType": target_type,
                "businessType": business_type,
                "nextCheckAt": next_check_at,
                "requestKey": request_key,
            }
        )

    return {
        "collectionRunId": collection_run_id,
        "collectionRunKey": normalized_key,
        "runStatus": run_status,
        "operationStatus": operation_status,
        "selectedTargetCount": selected_target_count,
        "targets": validated_targets,
        "duplicate": duplicate,
    }


def complete_base_amount_recheck_operation(
    endpoint_url: str,
    *,
    collection_run_id: int,
    selected_target_count: int,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    """Complete automatic BASE_AMOUNT and validate its terminal Backend result."""

    response_payload = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendBaseAmountRecheckError,
        timeout_seconds=timeout_seconds,
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(
        response_payload,
        BackendBaseAmountRecheckError,
    )

    response_run_id = payload.get("collectionRunId")
    if response_run_id != collection_run_id or isinstance(response_run_id, bool):
        raise BackendBaseAmountRecheckError(
            "Backend recheck complete collectionRunId mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if payload.get("operation") != "BASE_AMOUNT":
        raise BackendBaseAmountRecheckError(
            "Backend recheck complete operation mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    run_status = payload.get("runStatus")
    operation_status = payload.get("operationStatus")
    terminal_statuses = {"COMPLETED", "PARTIALLY_FAILED", "FAILED"}
    if run_status not in terminal_statuses or operation_status not in terminal_statuses:
        raise BackendBaseAmountRecheckError(
            "Backend recheck complete must return terminal statuses",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    duplicate = payload.get("duplicate")
    if not isinstance(duplicate, bool):
        raise BackendBaseAmountRecheckError(
            "Backend recheck complete duplicate must be a boolean",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    for field_name in (
        "totalNoticeCount",
        "hasRowsCount",
        "noRowsCount",
        "failedCount",
    ):
        _non_negative_int(payload, field_name, BackendBaseAmountRecheckError)
    target_summary = payload.get("targetSummary")
    if not isinstance(target_summary, dict):
        raise BackendBaseAmountRecheckError(
            "Backend recheck complete targetSummary is required",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    validated_summary = {
        field_name: _non_negative_int(
            target_summary,
            field_name,
            BackendBaseAmountRecheckError,
        )
        for field_name in (
            "selectedTargetCount",
            "sourcePayloadReceivedTargetCount",
            "externalCallFailedTargetCount",
            "missingTargetCount",
        )
    }
    if validated_summary["selectedTargetCount"] != selected_target_count:
        raise BackendBaseAmountRecheckError(
            "Backend recheck complete selectedTargetCount mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if validated_summary["selectedTargetCount"] != (
        validated_summary["sourcePayloadReceivedTargetCount"]
        + validated_summary["externalCallFailedTargetCount"]
        + validated_summary["missingTargetCount"]
    ) or validated_summary["missingTargetCount"] != 0:
        raise BackendBaseAmountRecheckError(
            "Backend recheck complete targetSummary is inconsistent",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    return {
        "collectionRunId": collection_run_id,
        "runStatus": str(run_status),
        "operation": "BASE_AMOUNT",
        "operationStatus": str(operation_status),
        "duplicate": duplicate,
    }


def complete_base_amount_collection_operation(
    endpoint_url: str,
    *,
    collection_run_id: int,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    """Complete a WINDOW or manual BASE_AMOUNT run and require success."""

    payload = complete_collection_operation(
        endpoint_url=endpoint_url,
        collection_run_id=collection_run_id,
        operation="BASE_AMOUNT",
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
    )
    operation_status = payload["operationStatus"]
    run_status = payload["runStatus"]
    if operation_status not in {"COMPLETED", "PARTIALLY_FAILED"}:
        raise BackendBaseAmountCollectionError(
            "Backend BASE_AMOUNT complete returned an unsuccessful terminal status",
            error_type=RemoteErrorType.REMOTE_BUSINESS_ERROR,
            retryable=False,
        )
    if run_status != operation_status:
        raise BackendBaseAmountCollectionError(
            "Backend BASE_AMOUNT complete Run and operation statuses mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if payload.get("targetSummary") is not None:
        raise BackendBaseAmountCollectionError(
            "Backend WINDOW or manual complete targetSummary must be null",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    return payload


def fetch_pending_base_amount_manual_request_ids(
    endpoint_url: str,
    limit: int = 50,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> list[int]:
    """Return validated request ids from the manual-collection recovery queue."""

    response_payload = _request_backend_json(
        requests.get,
        endpoint_url,
        BackendManualCollectionError,
        timeout_seconds=timeout_seconds,
        params={"limit": limit},
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(
        response_payload,
        BackendManualCollectionError,
    )

    requests_payload = payload.get("requests")
    if not isinstance(requests_payload, list):
        raise BackendManualCollectionError(
            "Backend pending manual requests must be a list",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    request_ids: list[int] = []
    for request_payload in requests_payload:
        if not isinstance(request_payload, dict):
            raise BackendManualCollectionError(
                "Backend pending manual request must be a JSON object",
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
        request_ids.append(
            _positive_int(
                request_payload,
                "requestId",
                BackendManualCollectionError,
            )
        )
        _non_empty_string(
            request_payload,
            "createdAt",
            BackendManualCollectionError,
        )

    if len(request_ids) != len(set(request_ids)):
        raise BackendManualCollectionError(
            "Backend pending manual requests contain duplicate requestIds",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    return request_ids


def claim_base_amount_manual_request(
    endpoint_url: str,
    request_id: int,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    """수동 요청 하나를 claim하고 검증된 업무 실행 context만 반환한다."""

    response_payload = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendManualCollectionError,
        timeout_seconds=timeout_seconds,
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(
        response_payload,
        BackendManualCollectionError,
    )

    response_request_id = payload.get("requestId")
    if (
        isinstance(response_request_id, bool)
        or not isinstance(response_request_id, int)
        or response_request_id != request_id
    ):
        raise BackendManualCollectionError(
            "Backend manual claim requestId mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    claimed = payload.get("claimed")
    if not isinstance(claimed, bool):
        raise BackendManualCollectionError(
            "Backend manual claim claimed must be a boolean",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    claimed_fields = (
        "collectionRunId",
        "bidNoticeId",
        "bidNtceNo",
        "bidNtceOrd",
        "targetType",
        "businessType",
        "requestKey",
        "processingToken",
    )
    if not claimed:
        if any(payload.get(field_name) is not None for field_name in claimed_fields):
            raise BackendManualCollectionError(
                "Backend unclaimed manual response contains execution fields",
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
        return {"requestId": request_id, "claimed": False}

    collection_run_id = _positive_int(
        payload,
        "collectionRunId",
        BackendManualCollectionError,
    )
    bid_notice_id = _positive_int(
        payload,
        "bidNoticeId",
        BackendManualCollectionError,
    )
    bid_ntce_no = _non_empty_string(
        payload,
        "bidNtceNo",
        BackendManualCollectionError,
    )
    bid_ntce_ord = _non_empty_string(
        payload,
        "bidNtceOrd",
        BackendManualCollectionError,
    )
    request_key = _non_empty_string(
        payload,
        "requestKey",
        BackendManualCollectionError,
    )
    processing_token = _non_empty_string(
        payload,
        "processingToken",
        BackendManualCollectionError,
    )
    business_type = _business_type(
        payload,
        "businessType",
        BackendManualCollectionError,
    )
    target_type = _validate_business_target_combination(
        business_type,
        payload.get("targetType"),
        BackendManualCollectionError,
        context="manual claim",
    )
    try:
        UUID(processing_token)
    except ValueError:
        raise BackendManualCollectionError(
            "Backend manual claim processingToken must be a UUID",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        ) from None

    return {
        "requestId": request_id,
        "claimed": True,
        "collectionRunId": collection_run_id,
        "bidNoticeId": bid_notice_id,
        "bidNtceNo": bid_ntce_no,
        "bidNtceOrd": bid_ntce_ord,
        "targetType": target_type,
        "businessType": business_type,
        "requestKey": request_key,
        "processingToken": processing_token,
    }


def report_base_amount_manual_collection_failure(
    endpoint_url: str,
    *,
    request_key: str,
    collection_run_id: int,
    bid_notice_id: int,
    business_type: str,
    target_type: str,
    manual_request_id: int,
    manual_processing_token: str,
    error_code: str,
    error_message: str,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    """claim fencing과 업무 유형을 포함해 최종 수동 Nara 실패만 보고한다."""

    _validate_safe_failure(
        request_key=request_key,
        collection_run_id=collection_run_id,
        bid_notice_id=bid_notice_id,
        business_type=business_type,
        target_type=target_type,
        error_code=error_code,
        error_message=error_message,
    )
    if (
        isinstance(manual_request_id, bool)
        or not isinstance(manual_request_id, int)
        or manual_request_id < 1
    ):
        raise ValueError("manual_request_id must be a positive integer")
    try:
        UUID(manual_processing_token)
    except ValueError:
        raise ValueError("manual_processing_token must be a UUID") from None

    response_payload = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendManualCollectionError,
        timeout_seconds=timeout_seconds,
        json={
            "requestKey": request_key,
            "collectionRunId": collection_run_id,
            "bidNoticeId": bid_notice_id,
            "businessType": business_type,
            "targetType": target_type,
            "manualCollectionRequestId": manual_request_id,
            "manualProcessingToken": manual_processing_token,
            "errorCode": error_code,
            "errorMessage": error_message,
        },
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(
        response_payload,
        BackendManualCollectionError,
    )
    return _validate_collection_failure_response(
        payload,
        request_key=request_key,
        error_class=BackendManualCollectionError,
        context="manual",
    )


def report_base_amount_automatic_collection_failure(
    endpoint_url: str,
    *,
    request_key: str,
    collection_run_id: int,
    bid_notice_id: int,
    business_type: str,
    target_type: str,
    next_check_at: str | None,
    error_code: str,
    error_message: str,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
    range_ownership: dict | None = None,
) -> dict[str, object]:
    """최종 원천 실패를 snapshot에 귀속한다. INITIAL은 owner와 null 예약을, 기존 재확인은 실제 예약을 요구한다."""

    _validate_safe_failure(
        request_key=request_key,
        collection_run_id=collection_run_id,
        bid_notice_id=bid_notice_id,
        business_type=business_type,
        target_type=target_type,
        error_code=error_code,
        error_message=error_message,
    )
    owner = range_owner_body(range_ownership)
    if owner:
        if next_check_at is not None:
            raise ValueError("Initial target next_check_at must be null")
    elif type(next_check_at) is not str or not next_check_at.strip():
        raise ValueError("next_check_at must be a non-empty string")

    response_payload = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendBaseAmountRecheckError,
        timeout_seconds=timeout_seconds,
        json={
            "requestKey": request_key,
            "collectionRunId": collection_run_id,
            "bidNoticeId": bid_notice_id,
            "businessType": business_type,
            "targetType": target_type,
            "nextCheckAt": next_check_at,
            "errorCode": error_code,
            "errorMessage": error_message,
            **owner,
        },
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(
        response_payload,
        BackendBaseAmountRecheckError,
    )
    return _validate_collection_failure_response(
        payload,
        request_key=request_key,
        error_class=BackendBaseAmountRecheckError,
        context="automatic",
    )
