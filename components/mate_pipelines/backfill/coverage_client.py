"""기존 Backend 전송 경계 위에 신규 백필의 엄격한 완료 계약을 연결한다."""

from mate_pipelines.backend.client import (
    BackendCollectionRunError,
    complete_collection_operation,
    create_collection_run,
    fetch_collection_operation_readiness,
)
from mate_pipelines.backfill.coverage import (
    build_coverage_request,
    coverage_is_verified,
    coverage_readiness,
    validate_coverage_run,
)
from mate_pipelines.backfill.planning import BackfillPlan, BackfillWindow


def create_coverage_run(
    endpoint_url: str,
    *,
    plan: BackfillPlan,
    window: BackfillWindow,
    operations: list[str],
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    """조회 계획을 명시해 Run을 생성하고 수락된 계획을 검증한 뒤에만 실행 문맥을 반환한다."""
    coverage = build_coverage_request(plan, window)
    if "BID_NOTICE_LIST" not in operations:
        raise ValueError("coverage run requires BID_NOTICE_LIST")
    legacy_window = window.source_window()
    response = create_collection_run(
        endpoint_url=endpoint_url,
        collection_run_key=window.run_key,
        collection_mode="BACKFILL",
        window_start=legacy_window["windowStart"],
        window_end=legacy_window["windowEnd"],
        operations=operations,
        timeout_seconds=timeout_seconds,
        auth_token=auth_token,
        coverage=coverage,
    )
    return validate_coverage_run(response, plan=plan, window=window)


def fetch_coverage_readiness(
    endpoint_url: str,
    *,
    collection_run_id: int,
    plan: BackfillPlan,
    window: BackfillWindow,
    poll_number: int,
    max_polls: int,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> bool:
    """동일 Run의 기존 readiness를 조회하고 새 완료 증거와 유한 대기 조건을 함께 적용한다."""
    build_coverage_request(plan, window)
    # 호출 횟수가 소진됐으면 불필요한 HTTP 조회도 시작하지 않는다.
    if (type(poll_number) is not int or type(max_polls) is not int
            or not 1 <= poll_number <= max_polls):
        raise ValueError("poll_number must be within max_polls")
    response = fetch_collection_operation_readiness(
        endpoint_url, collection_run_id, "BID_NOTICE_LIST", timeout_seconds, auth_token,
    )
    return coverage_readiness(
        response, collection_run_id=collection_run_id, plan=plan, window=window,
        poll_number=poll_number, max_polls=max_polls,
    )


def complete_coverage_operation(
    endpoint_url: str,
    *,
    collection_run_id: int,
    plan: BackfillPlan,
    window: BackfillWindow,
    timeout_seconds: int = 10,
    auth_token: str | None = None,
) -> dict[str, object]:
    """완료 HTTP 성공 뒤에도 정상 종료와 영속화된 목록 완료 근거를 확인한다."""
    build_coverage_request(plan, window)
    response = complete_collection_operation(
        endpoint_url, collection_run_id, "BID_NOTICE_LIST", timeout_seconds, auth_token,
    )
    if response.get("operationStatus") != "COMPLETED" or response.get("failedCount") != 0 or not coverage_is_verified(
        response.get("coverage"), plan=plan, window=window, require_persisted=True,
    ):
        raise BackendCollectionRunError("Backend coverage operation is not completed")
    return response
