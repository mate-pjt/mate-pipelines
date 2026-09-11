import json

import requests

from mate_pipelines.remote_errors import (
    RemoteCallError,
    RemoteErrorType,
    classify_http_status,
)


ACCEPTED_STATUSES = {
    "RECEIVED",
    "PROCESSED",
    "PARTIALLY_PROCESSED",
}
READINESS_COUNT_FIELDS = (
    "sourcePayloadCount",
    "pendingPayloadCount",
    "processedPayloadCount",
    "partiallyProcessedPayloadCount",
    "failedPayloadCount",
    "itemCount",
    "failedItemCount",
)
COLLECTION_RUN_STATUSES = {
    "RUNNING",
    "COMPLETED",
    "PARTIALLY_FAILED",
    "FAILED",
}
TERMINAL_OPERATION_STATUSES = {
    "COMPLETED",
    "PARTIALLY_FAILED",
    "FAILED",
    "SKIPPED",
    "ABORTED",
}
COMPLETE_COUNT_FIELDS = (
    "totalNoticeCount",
    "hasRowsCount",
    "noRowsCount",
    "failedCount",
)


class BackendRemoteError(RemoteCallError):
    """Mate Backend 호출에서 발생한 안전한 공통 오류다."""

    def __init__(
        self,
        message: str,
        *,
        error_type: RemoteErrorType = RemoteErrorType.CONTRACT_ERROR,
        retryable: bool = False,
        http_status: int | None = None,
    ) -> None:
        super().__init__(
            message,
            remote_system="MATE_BACKEND",
            error_type=error_type,
            retryable=retryable,
            http_status=http_status,
        )


class BackendIngestionError(BackendRemoteError):
    pass


class BackendTargetFetchError(BackendRemoteError):
    pass


class BackendCollectionRunError(BackendRemoteError):
    pass


def _request_backend_json(
    request_method,
    endpoint_url: str,
    error_class: type[BackendRemoteError],
    *,
    timeout_seconds: int,
    max_response_bytes: int | None = None,
    expected_success_status: int | None = None,
    **request_kwargs,
) -> dict[str, object]:
    """기존 호출은 유지하며 제한을 지정한 응답만 파싱 전 크기를 검산한다."""
    if expected_success_status is not None:
        if type(expected_success_status) is not int or not 200 <= expected_success_status <= 299:
            raise ValueError("expected_success_status must be an integer in 200..299")
        if max_response_bytes is None:
            raise ValueError("expected_success_status requires max_response_bytes")
    if max_response_bytes is not None:
        if type(max_response_bytes) is not int or not 1 <= max_response_bytes <= 8 * 1024 * 1024:
            raise ValueError("max_response_bytes must be an integer in 1..8388608")
        return _request_bounded_backend_json(
            request_method, endpoint_url, error_class, timeout_seconds=timeout_seconds,
            max_response_bytes=max_response_bytes, expected_success_status=expected_success_status, **request_kwargs,
        )
    try:
        response = request_method(
            endpoint_url,
            timeout=timeout_seconds,
            **request_kwargs,
        )
    except requests.Timeout:
        raise error_class(
            "Mate Backend request timed out",
            error_type=RemoteErrorType.TIMEOUT,
            retryable=True,
        ) from None
    except requests.ConnectionError:
        raise error_class(
            "Mate Backend connection failed",
            error_type=RemoteErrorType.CONNECTION_ERROR,
            retryable=True,
        ) from None
    except requests.RequestException:
        raise error_class(
            "Mate Backend request failed",
            error_type=RemoteErrorType.UNKNOWN_REMOTE_ERROR,
            retryable=True,
        ) from None

    status_code = getattr(response, "status_code", 200)
    if not isinstance(status_code, int):
        raise error_class(
            "Mate Backend HTTP status must be an integer",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if not 200 <= status_code <= 299:
        error_type, retryable = classify_http_status(status_code)
        raise error_class(
            f"Mate Backend HTTP request failed status={status_code}",
            error_type=error_type,
            retryable=retryable,
            http_status=status_code,
        )

    try:
        response_payload = response.json()
    except ValueError:
        raise error_class(
            "Mate Backend response is not valid JSON",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
            http_status=status_code,
        ) from None

    if not isinstance(response_payload, dict):
        raise error_class(
            "Mate Backend response is not a JSON object",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
            http_status=status_code,
        )

    return response_payload


def _request_bounded_backend_json(
    request_method, endpoint_url: str, error_class: type[BackendRemoteError], *,
    timeout_seconds: int, max_response_bytes: int, expected_success_status: int | None = None, **request_kwargs,
) -> dict[str, object]:
    """압축 해제된 본문을 유한하게 읽고 모든 종료 경로에서 응답을 닫는다.

    Content-Length는 실제 JSON 크기의 근거로 사용하지 않는다. stream 중 네트워크
    오류도 안전한 기존 오류로 변환하며 원문·URL·예외 메시지를 노출하지 않는다.
    timeout은 기존 요청 설정이며 전체 실행 deadline이나 자동 재시도를 제공하지 않는다.
    """
    response = None
    try:
        try:
            response = request_method(
                endpoint_url, timeout=timeout_seconds, **{**request_kwargs, "stream": True},
            )
            status_code = response.status_code
            if type(status_code) is not int:
                raise error_class("Mate Backend HTTP status must be an integer")
            if not 200 <= status_code <= 299:
                error_type, retryable = classify_http_status(status_code)
                raise error_class(
                    f"Mate Backend HTTP request failed status={status_code}",
                    error_type=error_type, retryable=retryable, http_status=status_code,
                )
            if expected_success_status is not None and status_code != expected_success_status:
                raise error_class("Mate Backend success HTTP status is unexpected", http_status=status_code)
            body = bytearray()
            for chunk in response.iter_content(chunk_size=64 * 1024):
                if not chunk:
                    continue
                if len(chunk) > max_response_bytes - len(body):
                    raise error_class("Mate Backend response exceeds byte limit", http_status=status_code)
                body.extend(chunk)
            try:
                response_payload = json.loads(body)
            except (ValueError, RecursionError):
                raise error_class("Mate Backend response is not valid JSON", http_status=status_code) from None
            if not isinstance(response_payload, dict):
                raise error_class("Mate Backend response is not a JSON object", http_status=status_code)
            return response_payload
        finally:
            if response is not None:
                response.close()
    except requests.Timeout:
        raise error_class(
            "Mate Backend request timed out", error_type=RemoteErrorType.TIMEOUT, retryable=True,
        ) from None
    except requests.ConnectionError:
        raise error_class(
            "Mate Backend connection failed", error_type=RemoteErrorType.CONNECTION_ERROR, retryable=True,
        ) from None
    except requests.RequestException:
        raise error_class(
            "Mate Backend request failed", error_type=RemoteErrorType.UNKNOWN_REMOTE_ERROR, retryable=True,
        ) from None


def build_source_payload_request(
    source: str,
    operation: str,
    collection_mode: str,
    request_key: str,
    request_params: dict[str, object],
    payload_json: dict[str, object],
    fetched_at: str,
    collection_run_id: int | None = None,
    collection_operation: str | None = None,
) -> dict[str, object]:
    request_payload: dict[str, object] = {
        "source": source,
        "operation": operation,
        "collectionMode": collection_mode,
        "requestKey": request_key,
        "requestParams": request_params,
        "payloadJson": payload_json,
        "fetchedAt": fetched_at,
    }
    if collection_run_id is not None:
        request_payload["collectionRunId"] = collection_run_id
    if collection_operation is not None:
        request_payload["collectionOperation"] = collection_operation

    return request_payload


def _raise_for_backend_rejection(
    response_payload: dict[str, object],
    request_key: str,
) -> None:
    status = response_payload.get("status")
    if not isinstance(status, str):
        raise BackendIngestionError(
            "Backend source payload status must be a string",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if status == "FAILED":
        raise BackendIngestionError(
            f"Backend rejected source payload requestKey={request_key} status=FAILED",
            error_type=RemoteErrorType.REMOTE_BUSINESS_ERROR,
            retryable=False,
        )
    if status not in ACCEPTED_STATUSES:
        raise BackendIngestionError(
            f"Backend rejected source payload requestKey={request_key} status={status}",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    response_request_key = response_payload.get("requestKey")
    if response_request_key is not None and not isinstance(response_request_key, str):
        raise BackendIngestionError(
            "Backend response requestKey must be a string",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if response_request_key is not None and response_request_key != request_key:
        raise BackendIngestionError(
            "Backend response requestKey mismatch "
            f"expected={request_key} actual={response_request_key}",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )


def _unwrap_backend_response(
    response_payload: dict[str, object],
    error_class: type[BackendRemoteError] = BackendIngestionError,
) -> dict[str, object]:
    # mate-backend controllers normally return CommonResponse: {"isSuccess": true, "data": {...}}.
    # Keep bare payload support so older local stubs and existing tests still behave predictably.
    if (
        "isSuccess" not in response_payload
        and "success" not in response_payload
        and "data" not in response_payload
    ):
        return response_payload

    is_success = response_payload.get("isSuccess", response_payload.get("success"))
    if is_success is not True:
        code = response_payload.get("code")
        safe_code = code if isinstance(code, (str, int)) else "UNKNOWN"
        raise error_class(
            f"Backend returned failure response code={safe_code}",
            error_type=RemoteErrorType.REMOTE_BUSINESS_ERROR,
            retryable=False,
        )

    data = response_payload.get("data")
    if not isinstance(data, dict):
        raise error_class(
            "Backend success response data is not a JSON object",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    return data


def post_source_payload_to_backend(
    endpoint_url: str,
    request_payload: dict[str, object],
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    headers = {"Content-Type": "application/json"}
    if auth_token:
        headers["Authorization"] = f"Bearer {auth_token}"

    response_payload = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendIngestionError,
        timeout_seconds=timeout_seconds,
        json=request_payload,
        headers=headers,
    )

    unwrapped_payload = _unwrap_backend_response(
        response_payload,
        BackendIngestionError,
    )

    request_key = request_payload["requestKey"]
    if not isinstance(request_key, str):
        raise BackendIngestionError(
            "Source payload requestKey must be a string",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    _raise_for_backend_rejection(unwrapped_payload, request_key)

    return unwrapped_payload


def _build_json_headers(auth_token: str | None = None) -> dict[str, str]:
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    if auth_token:
        headers["Authorization"] = f"Bearer {auth_token}"

    return headers


def _extract_collection_run_id(response_payload: dict[str, object]) -> int:
    collection_run_id = response_payload.get(
        "collectionRunId",
        response_payload.get("id"),
    )
    if isinstance(collection_run_id, bool):
        raise BackendCollectionRunError("Backend collection run id must be an integer")
    if isinstance(collection_run_id, int):
        return collection_run_id
    if isinstance(collection_run_id, str) and collection_run_id.strip():
        try:
            return int(collection_run_id)
        except ValueError:
            raise BackendCollectionRunError(
                "Backend collection run id must be an integer"
            ) from None

    raise BackendCollectionRunError("Backend collection run response does not contain id")


def create_collection_run(
    endpoint_url: str,
    collection_run_key: str,
    collection_mode: str,
    window_start: str,
    window_end: str,
    operations: list[str],
    timeout_seconds: int = 10,
    auth_token: str | None = None,
    coverage: dict[str, object] | None = None,
) -> dict[str, object]:
    """같은 키로 실행을 멱등 생성하며 신규 호출자가 지정한 경우에만 완료 증거 계획을 보낸다."""
    request_payload = {
        "collectionRunKey": collection_run_key,
        "collectionMode": collection_mode,
        "windowStart": window_start,
        "windowEnd": window_end,
        "operations": operations,
    }
    if coverage is not None:
        request_payload["coverage"] = coverage

    response_payload = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendCollectionRunError,
        timeout_seconds=timeout_seconds,
        json=request_payload,
        headers=_build_json_headers(auth_token),
    )

    unwrapped_payload = _unwrap_backend_response(
        response_payload,
        BackendCollectionRunError,
    )
    collection_run_id = _extract_collection_run_id(unwrapped_payload)

    return {
        **unwrapped_payload,
        "collectionRunId": collection_run_id,
    }


def complete_collection_operation(
    endpoint_url: str,
    collection_run_id: int,
    operation: str,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    # complete 호출도 retry될 수 있으므로 backend가 같은 operation 완료 요청을 멱등하게 처리한다.
    response_payload = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendCollectionRunError,
        timeout_seconds=timeout_seconds,
        headers=_build_json_headers(auth_token),
    )

    unwrapped_payload = _unwrap_backend_response(
        response_payload,
        BackendCollectionRunError,
    )

    response_collection_run_id = unwrapped_payload.get("collectionRunId")
    if (
        isinstance(response_collection_run_id, bool)
        or not isinstance(response_collection_run_id, int)
        or response_collection_run_id < 1
    ):
        raise BackendCollectionRunError(
            "Backend complete response collectionRunId must be a positive integer",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if response_collection_run_id != collection_run_id:
        raise BackendCollectionRunError(
            "Backend complete response collectionRunId mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    response_operation = unwrapped_payload.get("operation")
    if not isinstance(response_operation, str) or not response_operation.strip():
        raise BackendCollectionRunError(
            "Backend complete response operation must be a non-empty string",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if response_operation != operation:
        raise BackendCollectionRunError(
            "Backend complete response operation mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    run_status = unwrapped_payload.get("runStatus")
    if run_status not in COLLECTION_RUN_STATUSES:
        raise BackendCollectionRunError(
            "Backend complete response runStatus is invalid",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    operation_status = unwrapped_payload.get("operationStatus")
    if operation_status not in TERMINAL_OPERATION_STATUSES:
        raise BackendCollectionRunError(
            "Backend complete response operationStatus must be terminal",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    duplicate = unwrapped_payload.get("duplicate")
    if not isinstance(duplicate, bool):
        raise BackendCollectionRunError(
            "Backend complete response duplicate must be a boolean",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    for field_name in COMPLETE_COUNT_FIELDS:
        _required_non_negative_int(unwrapped_payload, field_name)

    target_summary = unwrapped_payload.get("targetSummary")
    if target_summary is not None and not isinstance(target_summary, dict):
        raise BackendCollectionRunError(
            "Backend complete response targetSummary must be an object or null",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    result = dict(unwrapped_payload)
    if operation == "BID_NOTICE_LIST":
        # 이후 Airflow branch가 사용할 값은 client 경계에서 한 번 검증해 둔다.
        result["totalNoticeCount"] = get_total_notice_count(result)

    return result


def fail_collection_operation(
    endpoint_url: str,
    collection_run_id: int,
    operation: str,
    error_code: str,
    error_message: str,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    """Close a failed operation without overriding an existing terminal result."""

    response_payload = _request_backend_json(
        requests.post,
        endpoint_url,
        BackendCollectionRunError,
        timeout_seconds=timeout_seconds,
        json={
            "errorCode": error_code,
            "errorMessage": error_message,
        },
        headers=_build_json_headers(auth_token),
    )
    unwrapped_payload = _unwrap_backend_response(
        response_payload,
        BackendCollectionRunError,
    )

    response_collection_run_id = unwrapped_payload.get("collectionRunId")
    if (
        isinstance(response_collection_run_id, bool)
        or not isinstance(response_collection_run_id, int)
        or response_collection_run_id < 1
    ):
        raise BackendCollectionRunError(
            "Backend failure response collectionRunId must be a positive integer",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if response_collection_run_id != collection_run_id:
        raise BackendCollectionRunError(
            "Backend failure response collectionRunId mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    response_operation = unwrapped_payload.get("operation")
    if not isinstance(response_operation, str) or not response_operation.strip():
        raise BackendCollectionRunError(
            "Backend failure response operation must be a non-empty string",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if response_operation != operation:
        raise BackendCollectionRunError(
            "Backend failure response operation mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    for field_name in ("runStatus", "operationStatus"):
        field_value = unwrapped_payload.get(field_name)
        if not isinstance(field_value, str) or not field_value.strip():
            raise BackendCollectionRunError(
                f"Backend failure response {field_name} must be a non-empty string",
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )

    duplicate = unwrapped_payload.get("duplicate")
    if not isinstance(duplicate, bool):
        raise BackendCollectionRunError(
            "Backend failure response duplicate must be a boolean",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    for field_name in ("skippedOperations", "abortedOperations"):
        field_value = unwrapped_payload.get(field_name)
        if not isinstance(field_value, list) or not all(
            isinstance(operation_name, str) and bool(operation_name.strip())
            for operation_name in field_value
        ):
            raise BackendCollectionRunError(
                (
                    f"Backend failure response {field_name} must be a list "
                    "of non-empty strings"
                ),
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )

    # A duplicate can report the terminal result committed before a response loss.
    return dict(unwrapped_payload)


def _required_non_negative_int(
    response_payload: dict[str, object],
    field_name: str,
) -> int:
    """Backend 숫자 계약에서 bool을 제외한 0 이상의 정수만 허용한다."""

    value = response_payload.get(field_name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise BackendCollectionRunError(
            f"Backend response {field_name} must be an integer",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if value < 0:
        raise BackendCollectionRunError(
            f"Backend response {field_name} must be non-negative",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    return value


def get_total_notice_count(response_payload: dict[str, object]) -> int:
    """공고 목록 complete 응답의 분기 기준을 공통 Backend 계약으로 검증한다."""

    return _required_non_negative_int(response_payload, "totalNoticeCount")


def _validate_collection_operation_readiness(
    response_payload: dict[str, object],
    collection_run_id: int,
    operation: str,
    *,
    require_target_summary: bool = False,
    allow_empty_initial_summary: bool = False,
) -> dict[str, object]:
    """기존 readiness를 검산하며 BASE INITIAL의 명시 0건 summary만 호출자 opt-in으로 허용한다."""
    if type(allow_empty_initial_summary) is not bool or (allow_empty_initial_summary and operation != "BASE_AMOUNT"):
        raise BackendCollectionRunError("Backend empty initial summary option is invalid",
            error_type=RemoteErrorType.CONTRACT_ERROR, retryable=False)
    response_collection_run_id = _required_non_negative_int(
        response_payload,
        "collectionRunId",
    )
    if response_collection_run_id < 1:
        raise BackendCollectionRunError(
            "Backend readiness collectionRunId must be positive",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if response_collection_run_id != collection_run_id:
        raise BackendCollectionRunError(
            "Backend readiness collectionRunId mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    response_operation = response_payload.get("operation")
    if not isinstance(response_operation, str):
        raise BackendCollectionRunError(
            "Backend readiness operation must be a string",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if response_operation != operation:
        raise BackendCollectionRunError(
            "Backend readiness operation mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    validated_payload = dict(response_payload)
    for field_name in READINESS_COUNT_FIELDS:
        validated_payload[field_name] = _required_non_negative_int(
            response_payload,
            field_name,
        )

    ready_to_complete = response_payload.get("readyToComplete")
    if not isinstance(ready_to_complete, bool):
        raise BackendCollectionRunError(
            "Backend readiness readyToComplete must be a boolean",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if ready_to_complete and validated_payload["pendingPayloadCount"] > 0:
        raise BackendCollectionRunError(
            "Backend readiness cannot be ready while source payloads are pending",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    validated_payload["readyToComplete"] = ready_to_complete

    target_summary = response_payload.get("targetSummary")
    if target_summary is None:
        if require_target_summary:
            raise BackendCollectionRunError(
                "Backend automatic readiness targetSummary is required",
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
        return validated_payload
    if not isinstance(target_summary, dict):
        raise BackendCollectionRunError(
            "Backend readiness targetSummary must be a JSON object or null",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    validated_summary = {
        field_name: _required_non_negative_int(target_summary, field_name)
        for field_name in (
            "selectedTargetCount",
            "sourcePayloadReceivedTargetCount",
            "externalCallFailedTargetCount",
            "missingTargetCount",
        )
    }
    if validated_summary["selectedTargetCount"] < 1 and not allow_empty_initial_summary:
        raise BackendCollectionRunError(
            "Backend automatic readiness selectedTargetCount must be positive",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if validated_summary["selectedTargetCount"] != (
        validated_summary["sourcePayloadReceivedTargetCount"]
        + validated_summary["externalCallFailedTargetCount"]
        + validated_summary["missingTargetCount"]
    ):
        raise BackendCollectionRunError(
            "Backend automatic readiness targetSummary count mismatch",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    validated_payload["targetSummary"] = validated_summary

    return validated_payload


def fetch_collection_operation_readiness(
    endpoint_url: str,
    collection_run_id: int,
    operation: str,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
    require_target_summary: bool = False,
) -> dict[str, object]:
    """특정 collection run operation의 비동기 처리 완료 준비 상태를 조회한다."""

    response_payload = _request_backend_json(
        requests.get,
        endpoint_url,
        BackendCollectionRunError,
        timeout_seconds=timeout_seconds,
        headers=_build_json_headers(auth_token),
    )
    unwrapped_payload = _unwrap_backend_response(
        response_payload,
        BackendCollectionRunError,
    )

    return _validate_collection_operation_readiness(
        unwrapped_payload,
        collection_run_id,
        operation,
        require_target_summary=require_target_summary,
    )


def _build_license_limit_collection_target_params(
    limit: int,
    business_type: str | None,
    mode: str,
    include_failed: bool,
    only_open: bool | None,
    from_bid_notice_date: str | None,
    to_bid_notice_date: str | None,
) -> dict[str, object]:
    params: dict[str, object] = {
        "mode": mode,
        "includeFailed": include_failed,
        "limit": limit,
    }
    if business_type is not None:
        params["businessType"] = business_type
    if only_open is not None:
        params["onlyOpen"] = only_open
    if from_bid_notice_date:
        params["fromBidNoticeDate"] = from_bid_notice_date
    if to_bid_notice_date:
        params["toBidNoticeDate"] = to_bid_notice_date

    return params


def fetch_license_limit_collection_targets(
    endpoint_url: str,
    limit: int,
    business_type: str | None = "공사",
    mode: str = "RECENT",
    include_failed: bool = False,
    only_open: bool | None = None,
    from_bid_notice_date: str | None = None,
    to_bid_notice_date: str | None = None,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> list[dict[str, object]]:
    headers = {"Accept": "application/json"}
    if auth_token:
        headers["Authorization"] = f"Bearer {auth_token}"

    response_payload = _request_backend_json(
        requests.get,
        endpoint_url,
        BackendTargetFetchError,
        timeout_seconds=timeout_seconds,
        params=_build_license_limit_collection_target_params(
            limit=limit,
            business_type=business_type,
            mode=mode,
            include_failed=include_failed,
            only_open=only_open,
            from_bid_notice_date=from_bid_notice_date,
            to_bid_notice_date=to_bid_notice_date,
        ),
        headers=headers,
    )

    unwrapped_payload = _unwrap_backend_response(
        response_payload,
        BackendTargetFetchError,
    )
    items = unwrapped_payload.get("items")
    if not isinstance(items, list):
        raise BackendTargetFetchError("Backend target response data.items is not a list")

    for item in items:
        if not isinstance(item, dict):
            raise BackendTargetFetchError("Backend target response item is not a JSON object")

    return items
