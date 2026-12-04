"""명시적 소비자 문맥으로 범위 시도의 claim·갱신·진행 HTTP만 호출한다."""

import requests

from mate_pipelines.backend.client import BackendCollectionRunError, _build_json_headers, _request_backend_json
from mate_pipelines.backfill.bound_contract import (
    BoundContext,
    long_string,
    require,
    validate_claim_response,
    validate_context,
    validate_progress_response,
    validate_renewal_response,
)
from mate_pipelines.backfill.renewal_key import build_renewal_key


def _endpoint(base_url: str, context: BoundContext, suffix: str) -> str:
    """승인된 base URL에 검산한 숫자 attempt 경로만 연결한다."""
    require(type(base_url) is str and bool(base_url) and base_url == base_url.strip())
    return f"{base_url.rstrip('/')}/internal/v1/nara/range-collection/attempts/{context.attempt_id}/{suffix}"


def _data(response: object) -> dict:
    """bare payload나 실패 envelope를 채택하지 않고 고정 오류만 반환한다."""
    require(type(response) is dict and response.get("isSuccess") is True and type(response.get("data")) is dict)
    return response["data"]


def _identity(context: BoundContext) -> dict[str, str]:
    """최초 claim 소유자의 동일 identity만 POST 본문으로 직렬화한다."""
    validate_context(context)
    return {"requestId": context.request_id, "targetId": context.target_id,
            "dagRunId": context.dag_run_id, "claimKey": context.claim_key()}


def claim_attempt(base_url: str, *, context: BoundContext, timeout_seconds: int = 10,
                  auth_token: str | None = None) -> dict:
    """준비된 시도를 claim하거나 동일 key 결과를 복원하고 실제 연결을 대조한다."""
    body = _identity(context)
    response = _request_backend_json(requests.post, _endpoint(base_url, context, "claim"), BackendCollectionRunError,
        timeout_seconds=timeout_seconds, max_response_bytes=8 * 1024 * 1024, expected_success_status=200,
        headers=_build_json_headers(auth_token), json=body)
    return validate_claim_response(_data(response), context)


def renew_attempt_lease(base_url: str, *, context: BoundContext, renewal_sequence: str,
                        timeout_seconds: int = 10, auth_token: str | None = None) -> dict:
    """서버 제공 순번의 동일 갱신을 전송하고 원수락·현재 상태를 별개로 검산한다."""
    body = _identity(context)
    require(context.claim is not None)
    sequence = long_string(renewal_sequence)
    body.update(generation=context.claim.generation, renewalSequence=renewal_sequence,
                renewalKey=build_renewal_key(attempt_id=long_string(context.attempt_id),
                    generation=long_string(context.claim.generation), renewal_sequence=sequence))
    response = _request_backend_json(
        requests.post,
        _endpoint(base_url, context, "lease-renewals"),
        BackendCollectionRunError,
        timeout_seconds=timeout_seconds,
        max_response_bytes=8 * 1024 * 1024,
        expected_success_status=200,
        headers=_build_json_headers(auth_token),
        json=body,
    )
    return validate_renewal_response(_data(response), context, renewal_sequence)


def fetch_attempt_progress(base_url: str, *, context: BoundContext, timeout_seconds: int = 10,
                           auth_token: str | None = None) -> dict:
    """같은 대상의 실제 현황만 읽고 재수집이나 쓰기 허가를 생성하지 않는다."""
    validate_context(context)
    response = _request_backend_json(
        requests.get,
        _endpoint(base_url, context, "progress"),
        BackendCollectionRunError,
        timeout_seconds=timeout_seconds,
        max_response_bytes=8 * 1024 * 1024,
        expected_success_status=200,
        headers=_build_json_headers(auth_token),
        params={"requestId": context.request_id, "targetId": context.target_id},
    )
    return validate_progress_response(_data(response), context)


def fetch_bootstrap_progress(base_url: str, *, identity: dict, dag_run_id: str,
                             timeout_seconds: int = 10, auth_token: str | None = None) -> tuple:
    """실제 실행의 세 ID로 최초 progress를 읽고 서버 frozen plan에서 문맥을 만든다."""
    from mate_pipelines.backfill.bound_bootstrap import bootstrap_context, bound_identity
    require(bound_identity(identity, dag_run_id) == identity)
    require(type(base_url) is str and bool(base_url) and base_url == base_url.strip())
    endpoint = f"{base_url.rstrip('/')}/internal/v1/nara/range-collection/attempts/{identity['attemptId']}/progress"
    response = _request_backend_json(requests.get, endpoint, BackendCollectionRunError,
        timeout_seconds=timeout_seconds, max_response_bytes=8 * 1024 * 1024, expected_success_status=200,
        headers=_build_json_headers(auth_token), params={k: identity[k] for k in ("requestId", "targetId")})
    data = _data(response)
    return bootstrap_context(data, identity=identity, dag_run_id=dag_run_id), data


def post_attempt_terminal(base_url: str, *, context: BoundContext, report: dict,
                          timeout_seconds: int = 10, auth_token: str | None = None) -> dict:
    """고정 typed report만 전송하며 HTTP 수락을 수집 성공으로 바꾸지 않는다."""
    from mate_pipelines.backfill.bound_terminal import validate_report, validate_terminal_response
    validate_report(report, context)
    response = _request_backend_json(requests.post, _endpoint(base_url, context, "terminal"), BackendCollectionRunError,
        timeout_seconds=timeout_seconds, max_response_bytes=8 * 1024 * 1024, expected_success_status=200,
        headers=_build_json_headers(auth_token), json=report)
    return validate_terminal_response(_data(response), context, report)


def fetch_bound_readiness(base_url: str, *, context: BoundContext,
                          timeout_seconds: int = 10, auth_token: str | None = None) -> dict:
    """기존 readiness를 크기 제한 안에서 읽고 실제 bound run의 그룹 근거를 검산한다."""
    from mate_pipelines.backfill.bound_terminal import validate_readiness
    validate_context(context)
    require(context.claim is not None)
    endpoint = (f"{base_url.rstrip('/')}/internal/v1/nara/collection-runs/{context.claim.run_id}"
                "/operations/BID_NOTICE_LIST/readiness")
    response = _request_backend_json(requests.get, endpoint, BackendCollectionRunError,
        timeout_seconds=timeout_seconds, max_response_bytes=8 * 1024 * 1024, expected_success_status=200,
        headers=_build_json_headers(auth_token))
    return validate_readiness(_data(response), context)
