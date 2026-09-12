"""Mate Backend contract for automatic purchase-item collection."""

import re
from uuid import UUID

import requests

from mate_pipelines.backend.client import (
    BackendRemoteError,
    _build_json_headers,
    _request_backend_json,
    _unwrap_backend_response,
    complete_collection_operation,
    post_source_payload_to_backend,
)
from mate_pipelines.remote_errors import RemoteErrorType
from mate_pipelines.backend.range_ownership import range_owner_body


PURCHASE_ITEM_OPERATION = "PURCHASE_ITEM"
PURCHASE_ITEM_BUSINESS_TYPES = {"GOODS", "SERVICE"}
PURCHASE_ITEM_SOURCE_OPERATIONS = {
    "GOODS": "getBidPblancListInfoThngPurchsObjPrdct",
    "SERVICE": "getBidPblancListInfoServcPurchsObjPrdct",
}
PURCHASE_ITEM_TERMINAL_STATUSES = {"COMPLETED", "PARTIALLY_FAILED", "FAILED"}
PURCHASE_ITEM_MANUAL_SUCCESS_STATUSES = {"SUCCEEDED", "NO_DATA"}
PURCHASE_ITEM_MANUAL_TERMINAL_STATUSES = {
    *PURCHASE_ITEM_MANUAL_SUCCESS_STATUSES,
    "FAILED",
}
MAX_AUTOMATIC_UNRESOLVED_TARGETS = 1000
SAFE_ERROR_CODE_PATTERN = re.compile(r"[A-Z][A-Z0-9_.-]{0,99}")


class BackendPurchaseItemError(BackendRemoteError):
    pass


def _contract_error(message: str) -> BackendPurchaseItemError:
    return BackendPurchaseItemError(
        message,
        error_type=RemoteErrorType.CONTRACT_ERROR,
        retryable=False,
    )


def _positive_int(payload: dict[str, object], field_name: str) -> int:
    value = payload.get(field_name)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise _contract_error(f"Backend {field_name} must be a positive integer")
    return value


def _non_negative_int(payload: dict[str, object], field_name: str) -> int:
    value = payload.get(field_name)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise _contract_error(f"Backend {field_name} must be a non-negative integer")
    return value


def _non_empty_string(payload: dict[str, object], field_name: str) -> str:
    value = payload.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise _contract_error(f"Backend {field_name} must be a non-empty string")
    return value


def _uuid_string(payload: dict[str, object], field_name: str) -> str:
    value = _non_empty_string(payload, field_name)
    try:
        UUID(value)
    except ValueError:
        raise _contract_error(f"Backend {field_name} must be a UUID") from None
    return value


def _validate_identity(
    payload: dict[str, object],
    *,
    collection_run_id: int,
) -> None:
    if _positive_int(payload, "collectionRunId") != collection_run_id:
        raise _contract_error("Backend purchase-item collectionRunId mismatch")
    if payload.get("operation") != PURCHASE_ITEM_OPERATION:
        raise _contract_error("Backend purchase-item operation mismatch")


def create_purchase_item_target_snapshot(
    endpoint_url: str,
    *,
    collection_run_id: int,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
    range_ownership: dict | None = None,
) -> dict[str, object]:
    """기존 snapshot을 생성하며 bound 호출만 검산된 owner 본문을 추가한다."""
    owner = range_owner_body(range_ownership)
    response = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendPurchaseItemError,
        timeout_seconds=timeout_seconds,
        headers=_build_json_headers(auth_token),
        **({"json": owner, "max_response_bytes": 8 * 1024 * 1024} if owner else {}),
    )
    payload = _unwrap_backend_response(response, BackendPurchaseItemError)
    _validate_identity(payload, collection_run_id=collection_run_id)

    selected_count = _non_negative_int(payload, "selectedTargetCount")
    goods_count = _non_negative_int(payload, "goodsTargetCount")
    service_count = _non_negative_int(payload, "serviceTargetCount")
    if selected_count != goods_count + service_count:
        raise _contract_error("Backend purchase-item snapshot count mismatch")
    if not isinstance(payload.get("duplicate"), bool):
        raise _contract_error("Backend purchase-item snapshot duplicate must be boolean")

    return {
        "collectionRunId": collection_run_id,
        "selectedTargetCount": selected_count,
        "goodsTargetCount": goods_count,
        "serviceTargetCount": service_count,
        "duplicate": payload["duplicate"],
    }


def post_purchase_item_source_payload(
    endpoint_url: str,
    *,
    request_payload: dict[str, object],
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    if request_payload.get("collectionOperation") != PURCHASE_ITEM_OPERATION:
        raise ValueError("purchase-item collectionOperation is invalid")
    manual_request_id = request_payload.get("manualCollectionRequestId")
    manual_token = request_payload.get("manualProcessingToken")
    is_manual = request_payload.get("collectionMode") == "MANUAL_REPAIR"
    if is_manual:
        if (
            isinstance(manual_request_id, bool)
            or not isinstance(manual_request_id, int)
            or manual_request_id < 1
            or not isinstance(manual_token, str)
        ):
            raise ValueError("manual purchase-item fencing fields are required")
        try:
            UUID(manual_token)
        except ValueError:
            raise ValueError("manualProcessingToken must be a UUID") from None
    elif manual_request_id is not None or manual_token is not None:
        raise ValueError("automatic purchase-item payload cannot contain manual fields")
    request_params = request_payload.get("requestParams")
    if not isinstance(request_params, dict):
        raise ValueError("purchase-item requestParams must be an object")
    query_type = request_params.get("inqryDiv")
    page_no = request_params.get("pageNo")
    if isinstance(page_no, bool) or not isinstance(page_no, int) or page_no < 1:
        raise ValueError("purchase-item requestParams.pageNo is invalid")
    if query_type == "1":
        if (
            "collectionTargetId" in request_payload
            or "targetPageCount" in request_payload
        ):
            raise ValueError("window purchase-item payload must not contain target fields")
    elif query_type == "2":
        for field_name in ("bidNtceNo", "bidNtceOrd"):
            value = request_params.get(field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(
                    f"purchase-item requestParams.{field_name} must be a non-empty string"
                )
        collection_target_id = request_payload.get("collectionTargetId")
        target_page_count = request_payload.get("targetPageCount")
        request_key = request_payload.get("requestKey")
        if (
            isinstance(collection_target_id, bool)
            or not isinstance(collection_target_id, int)
            or collection_target_id < 1
            or isinstance(target_page_count, bool)
            or not isinstance(target_page_count, int)
            or target_page_count < page_no
            or not isinstance(request_key, str)
            or not request_key.endswith(f":page={page_no}")
            or not request_key.removesuffix(f":page={page_no}")
        ):
            raise ValueError("direct purchase-item target page contract is invalid")
    else:
        raise ValueError("purchase-item requestParams.inqryDiv must be 1 or 2")
    return post_source_payload_to_backend(
        endpoint_url=endpoint_url,
        request_payload=request_payload,
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
    )


def fetch_purchase_item_readiness(
    endpoint_url: str,
    *,
    collection_run_id: int,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    response = _request_backend_json(
        requests.get,
        endpoint_url,
        BackendPurchaseItemError,
        timeout_seconds=timeout_seconds,
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(response, BackendPurchaseItemError)
    _validate_identity(payload, collection_run_id=collection_run_id)

    validated = dict(payload)
    for field_name in (
        "sourcePayloadCount",
        "pendingPayloadCount",
        "processedPayloadCount",
        "partiallyProcessedPayloadCount",
        "failedPayloadCount",
        "itemCount",
        "failedItemCount",
    ):
        validated[field_name] = _non_negative_int(payload, field_name)

    ready = payload.get("readyToComplete")
    if not isinstance(ready, bool):
        raise _contract_error("Backend purchase-item readyToComplete must be boolean")
    validated["readyToComplete"] = ready

    summary = payload.get("targetSummary")
    if not isinstance(summary, dict):
        raise _contract_error("Backend purchase-item targetSummary is required")
    validated_summary = {
        name: _non_negative_int(summary, name)
        for name in (
            "selectedTargetCount",
            "sourcePayloadReceivedTargetCount",
            "externalCallFailedTargetCount",
            "skippedTargetCount",
            "missingTargetCount",
        )
    }
    if validated_summary["selectedTargetCount"] != (
        validated_summary["sourcePayloadReceivedTargetCount"]
        + validated_summary["externalCallFailedTargetCount"]
        + validated_summary["skippedTargetCount"]
        + validated_summary["missingTargetCount"]
    ):
        raise _contract_error("Backend purchase-item targetSummary count mismatch")
    if ready and (
        validated["pendingPayloadCount"] > 0
        or validated["failedPayloadCount"] > 0
        or validated_summary["missingTargetCount"] > 0
    ):
        raise _contract_error("Backend purchase-item readiness is inconsistent")
    validated["targetSummary"] = validated_summary
    return validated


def fetch_unresolved_purchase_item_targets(
    endpoint_url: str,
    *,
    collection_run_id: int,
    limit: int = MAX_AUTOMATIC_UNRESOLVED_TARGETS,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> list[dict[str, object]]:
    if limit != MAX_AUTOMATIC_UNRESOLVED_TARGETS:
        raise ValueError("automatic unresolved target limit must be 1000")
    response = _request_backend_json(
        requests.get,
        endpoint_url,
        BackendPurchaseItemError,
        timeout_seconds=timeout_seconds,
        params={"limit": limit},
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(response, BackendPurchaseItemError)
    if _positive_int(payload, "collectionRunId") != collection_run_id:
        raise _contract_error(
            "Backend unresolved purchase-item collectionRunId mismatch"
        )
    if _positive_int(payload, "limit") != limit:
        raise _contract_error("Backend unresolved purchase-item limit mismatch")

    targets = payload.get("targets")
    if not isinstance(targets, list):
        raise _contract_error("Backend unresolved purchase-item targets must be a list")
    if len(targets) > limit:
        raise _contract_error("Backend unresolved purchase-item targets exceed limit=1000")
    if _non_negative_int(payload, "targetCount") != len(targets):
        raise _contract_error("Backend unresolved targetCount mismatch")

    validated_targets: list[dict[str, object]] = []
    target_ids: set[int] = set()
    request_keys: set[str] = set()
    for target in targets:
        if not isinstance(target, dict):
            raise _contract_error("Backend unresolved target must be an object")
        target_id = _positive_int(target, "targetId")
        bid_notice_id = _positive_int(target, "bidNoticeId")
        bid_ntce_no = _non_empty_string(target, "bidNtceNo")
        bid_ntce_ord = _non_empty_string(target, "bidNtceOrd")
        business_type = _non_empty_string(target, "businessType")
        direct_request_key = _non_empty_string(target, "directRequestKey")
        if business_type not in PURCHASE_ITEM_BUSINESS_TYPES:
            raise _contract_error("Backend unresolved businessType is invalid")
        if target_id in target_ids or direct_request_key in request_keys:
            raise _contract_error("Backend unresolved targets contain duplicates")
        target_ids.add(target_id)
        request_keys.add(direct_request_key)
        validated_targets.append(
            {
                "targetId": target_id,
                "bidNoticeId": bid_notice_id,
                "bidNtceNo": bid_ntce_no,
                "bidNtceOrd": bid_ntce_ord,
                "businessType": business_type,
                "directRequestKey": direct_request_key,
            }
        )
    return validated_targets


def report_purchase_item_collection_failure(
    endpoint_url: str,
    *,
    collection_run_id: int,
    collection_target_id: int,
    direct_request_key: str,
    error_code: str,
    error_message: str,
    failed_at: str,
    manual_collection_request_id: int | None = None,
    manual_processing_token: str | None = None,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
    range_ownership: dict | None = None,
) -> dict[str, object]:
    """원천 실패를 기존 target에 기록하며 manual과 range owner를 혼합하지 않는다."""
    owner = range_owner_body(range_ownership)
    if owner and manual_collection_request_id is not None:
        raise ValueError("Manual and range ownership cannot be combined")
    if collection_run_id < 1 or isinstance(collection_run_id, bool):
        raise ValueError("collection_run_id must be a positive integer")
    if collection_target_id < 1 or isinstance(collection_target_id, bool):
        raise ValueError("collection_target_id must be a positive integer")
    if not direct_request_key.strip():
        raise ValueError("direct_request_key must be non-empty")
    if SAFE_ERROR_CODE_PATTERN.fullmatch(error_code) is None:
        raise ValueError("error_code does not satisfy the Backend safety contract")
    if not error_message.strip() or len(error_message) > 1000:
        raise ValueError("error_message must contain between 1 and 1000 characters")
    if not failed_at.strip():
        raise ValueError("failed_at must be non-empty")
    if (manual_collection_request_id is None) != (manual_processing_token is None):
        raise ValueError("manual failure fencing fields must be supplied together")
    if manual_collection_request_id is not None:
        if (
            isinstance(manual_collection_request_id, bool)
            or not isinstance(manual_collection_request_id, int)
            or manual_collection_request_id < 1
        ):
            raise ValueError("manual_collection_request_id must be a positive integer")
        try:
            UUID(str(manual_processing_token))
        except ValueError:
            raise ValueError("manual_processing_token must be a UUID") from None

    request_body: dict[str, object] = {
        **owner,
        "collectionRunId": collection_run_id,
        "collectionTargetId": collection_target_id,
        "directRequestKey": direct_request_key,
        "errorCode": error_code,
        "errorMessage": error_message,
        "failedAt": failed_at,
    }
    if manual_collection_request_id is not None:
        request_body["manualCollectionRequestId"] = manual_collection_request_id
        request_body["manualProcessingToken"] = str(manual_processing_token)

    response = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendPurchaseItemError,
        timeout_seconds=timeout_seconds,
        json=request_body,
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(response, BackendPurchaseItemError)
    if _positive_int(payload, "collectionRunId") != collection_run_id:
        raise _contract_error("Backend purchase-item failure collectionRunId mismatch")
    if _positive_int(payload, "collectionTargetId") != collection_target_id:
        raise _contract_error("Backend purchase-item failure collectionTargetId mismatch")
    if payload.get("outcome") != "EXTERNAL_FAILED":
        raise _contract_error("Backend purchase-item failure outcome mismatch")
    if not isinstance(payload.get("duplicate"), bool):
        raise _contract_error("Backend purchase-item failure duplicate must be boolean")
    return dict(payload)


def claim_purchase_item_manual_request(
    endpoint_url: str,
    *,
    request_id: int,
    trigger_generation: int,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    if isinstance(request_id, bool) or not isinstance(request_id, int) or request_id < 1:
        raise ValueError("request_id must be a positive integer")
    if (
        isinstance(trigger_generation, bool)
        or not isinstance(trigger_generation, int)
        or trigger_generation < 1
    ):
        raise ValueError("trigger_generation must be a positive integer")
    response = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendPurchaseItemError,
        timeout_seconds=timeout_seconds,
        json={"triggerGeneration": trigger_generation},
        headers=_build_json_headers(auth_token),
    )
    payload = _unwrap_backend_response(response, BackendPurchaseItemError)
    if _positive_int(payload, "requestId") != request_id:
        raise _contract_error("Backend purchase-item manual claim requestId mismatch")
    if _positive_int(payload, "triggerGeneration") != trigger_generation:
        raise _contract_error(
            "Backend purchase-item manual claim triggerGeneration mismatch"
        )
    claimed = payload.get("claimed")
    if not isinstance(claimed, bool):
        raise _contract_error("Backend purchase-item manual claim claimed must be boolean")

    execution_fields = (
        "collectionRunId",
        "collectionMode",
        "collectionOperation",
        "collectionTargetId",
        "bidNoticeId",
        "bidNtceNo",
        "bidNtceOrd",
        "businessType",
        "sourceOperation",
        "directRequestKey",
        "processingToken",
    )
    if not claimed:
        if any(payload.get(field_name) is not None for field_name in execution_fields):
            raise _contract_error(
                "Backend unclaimed purchase-item response contains execution fields"
            )
        return {
            "requestId": request_id,
            "triggerGeneration": trigger_generation,
            "claimed": False,
        }

    if payload.get("collectionMode") != "MANUAL_REPAIR":
        raise _contract_error("Backend purchase-item manual collectionMode mismatch")
    if payload.get("collectionOperation") != PURCHASE_ITEM_OPERATION:
        raise _contract_error("Backend purchase-item manual operation mismatch")
    business_type = _non_empty_string(payload, "businessType")
    source_operation = _non_empty_string(payload, "sourceOperation")
    if business_type not in PURCHASE_ITEM_BUSINESS_TYPES:
        raise _contract_error("Backend purchase-item manual businessType is invalid")
    if source_operation != PURCHASE_ITEM_SOURCE_OPERATIONS[business_type]:
        raise _contract_error("Backend purchase-item manual sourceOperation mismatch")

    return {
        "requestId": request_id,
        "triggerGeneration": trigger_generation,
        "claimed": True,
        "collectionRunId": _positive_int(payload, "collectionRunId"),
        "collectionMode": "MANUAL_REPAIR",
        "collectionOperation": PURCHASE_ITEM_OPERATION,
        "collectionTargetId": _positive_int(payload, "collectionTargetId"),
        "bidNoticeId": _positive_int(payload, "bidNoticeId"),
        "bidNtceNo": _non_empty_string(payload, "bidNtceNo"),
        "bidNtceOrd": _non_empty_string(payload, "bidNtceOrd"),
        "businessType": business_type,
        "sourceOperation": source_operation,
        "directRequestKey": _non_empty_string(payload, "directRequestKey"),
        "processingToken": _uuid_string(payload, "processingToken"),
    }


def _validate_manual_terminal_response(
    payload: dict[str, object],
    *,
    request_id: int,
) -> dict[str, object]:
    if _positive_int(payload, "requestId") != request_id:
        raise _contract_error("Backend purchase-item manual terminal requestId mismatch")
    _positive_int(payload, "collectionRunId")
    if payload.get("operation") != PURCHASE_ITEM_OPERATION:
        raise _contract_error("Backend purchase-item manual terminal operation mismatch")
    status = _non_empty_string(payload, "status")
    operation_status = _non_empty_string(payload, "operationStatus")
    if status not in PURCHASE_ITEM_MANUAL_TERMINAL_STATUSES:
        raise _contract_error("Backend purchase-item manual status is not terminal")
    expected_operation_status = "COMPLETED" if status in PURCHASE_ITEM_MANUAL_SUCCESS_STATUSES else "FAILED"
    if operation_status != expected_operation_status:
        raise _contract_error("Backend purchase-item manual terminal status mismatch")
    if not isinstance(payload.get("duplicate"), bool):
        raise _contract_error("Backend purchase-item manual duplicate must be boolean")
    return dict(payload)


def complete_purchase_item_manual_request(
    endpoint_url: str,
    *,
    request_id: int,
    manual_processing_token: str,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    UUID(manual_processing_token)
    response = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendPurchaseItemError,
        timeout_seconds=timeout_seconds,
        json={"manualProcessingToken": manual_processing_token},
        headers=_build_json_headers(auth_token),
    )
    return _validate_manual_terminal_response(
        _unwrap_backend_response(response, BackendPurchaseItemError),
        request_id=request_id,
    )


def fail_purchase_item_manual_request(
    endpoint_url: str,
    *,
    request_id: int,
    manual_processing_token: str,
    error_code: str,
    error_message: str,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    UUID(manual_processing_token)
    if SAFE_ERROR_CODE_PATTERN.fullmatch(error_code) is None:
        raise ValueError("error_code does not satisfy the Backend safety contract")
    if not error_message.strip() or len(error_message) > 1000:
        raise ValueError("error_message must contain between 1 and 1000 characters")
    response = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendPurchaseItemError,
        timeout_seconds=timeout_seconds,
        json={
            "manualProcessingToken": manual_processing_token,
            "errorCode": error_code,
            "errorMessage": error_message,
        },
        headers=_build_json_headers(auth_token),
    )
    payload = _validate_manual_terminal_response(
        _unwrap_backend_response(response, BackendPurchaseItemError),
        request_id=request_id,
    )
    return payload


def is_purchase_item_manual_ownership_conflict(error: BaseException) -> bool:
    current: BaseException | None = error
    while current is not None:
        if isinstance(current, BackendPurchaseItemError) and current.http_status == 409:
            return True
        current = current.__cause__
    return False


def complete_purchase_item_operation(
    endpoint_url: str,
    *,
    collection_run_id: int,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    result = complete_collection_operation(
        endpoint_url=endpoint_url,
        collection_run_id=collection_run_id,
        operation=PURCHASE_ITEM_OPERATION,
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
    )
    if result.get("operationStatus") not in PURCHASE_ITEM_TERMINAL_STATUSES:
        raise _contract_error("Backend purchase-item complete status is invalid")
    return result
