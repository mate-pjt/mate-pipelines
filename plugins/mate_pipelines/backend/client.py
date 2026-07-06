import requests


ACCEPTED_STATUSES = {
    "RECEIVED",
    "PROCESSED",
    "PROCESSED_WITH_ERRORS",
    "PARTIALLY_PROCESSED",
}


class BackendIngestionError(RuntimeError):
    pass


class BackendTargetFetchError(RuntimeError):
    pass


def build_source_payload_request(
    source: str,
    operation: str,
    collection_mode: str,
    request_key: str,
    request_params: dict[str, object],
    payload_json: dict[str, object],
    fetched_at: str,
) -> dict[str, object]:
    return {
        "source": source,
        "operation": operation,
        "collectionMode": collection_mode,
        "requestKey": request_key,
        "requestParams": request_params,
        "payloadJson": payload_json,
        "fetchedAt": fetched_at,
    }


def _raise_for_backend_rejection(
    response_payload: dict[str, object],
    request_key: str,
) -> None:
    status = response_payload.get("status")
    if status not in ACCEPTED_STATUSES:
        raise BackendIngestionError(
            f"Backend rejected source payload requestKey={request_key} status={status}"
        )

    response_request_key = response_payload.get("requestKey")
    if response_request_key is not None and response_request_key != request_key:
        raise BackendIngestionError(
            "Backend response requestKey mismatch "
            f"expected={request_key} actual={response_request_key}"
        )


def _unwrap_backend_response(response_payload: dict[str, object]) -> dict[str, object]:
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
        message = response_payload.get("message")
        raise BackendIngestionError(
            f"Backend returned failure response code={code} message={message}"
        )

    data = response_payload.get("data")
    if not isinstance(data, dict):
        raise BackendIngestionError("Backend success response data is not a JSON object")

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

    response = requests.post(
        endpoint_url,
        json=request_payload,
        headers=headers,
        timeout=timeout_seconds,
    )
    response.raise_for_status()

    response_payload = response.json()
    if not isinstance(response_payload, dict):
        raise BackendIngestionError("Backend response is not a JSON object")

    unwrapped_payload = _unwrap_backend_response(response_payload)

    request_key = request_payload["requestKey"]
    if not isinstance(request_key, str):
        raise BackendIngestionError("Source payload requestKey must be a string")

    _raise_for_backend_rejection(unwrapped_payload, request_key)

    return unwrapped_payload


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

    response = requests.get(
        endpoint_url,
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
        timeout=timeout_seconds,
    )
    response.raise_for_status()

    response_payload = response.json()
    if not isinstance(response_payload, dict):
        raise BackendTargetFetchError("Backend target response is not a JSON object")

    unwrapped_payload = _unwrap_backend_response(response_payload)
    items = unwrapped_payload.get("items")
    if not isinstance(items, list):
        raise BackendTargetFetchError("Backend target response data.items is not a list")

    for item in items:
        if not isinstance(item, dict):
            raise BackendTargetFetchError("Backend target response item is not a JSON object")

    return items
