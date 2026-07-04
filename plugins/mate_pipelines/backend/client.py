import requests


ACCEPTED_STATUSES = {
    "RECEIVED",
    "PROCESSED",
    "PROCESSED_WITH_ERRORS",
}


class BackendIngestionError(RuntimeError):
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
