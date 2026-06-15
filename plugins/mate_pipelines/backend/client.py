import requests


ACCEPTED_STATUS = "RECEIVED"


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
    if status != ACCEPTED_STATUS:
        raise BackendIngestionError(
            f"Backend rejected source payload requestKey={request_key} status={status}"
        )

    response_request_key = response_payload.get("requestKey")
    if response_request_key is not None and response_request_key != request_key:
        raise BackendIngestionError(
            "Backend response requestKey mismatch "
            f"expected={request_key} actual={response_request_key}"
        )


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

    request_key = request_payload["requestKey"]
    if not isinstance(request_key, str):
        raise BackendIngestionError("Source payload requestKey must be a string")

    _raise_for_backend_rejection(response_payload, request_key)

    return response_payload
