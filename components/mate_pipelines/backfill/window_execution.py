"""승인된 한 window만 유한하게 처리하며 완료 판정은 Backend 증거에 맡긴다."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from mate_pipelines.backfill.planning import BackfillGroup, BackfillPlan, BackfillWindow

if TYPE_CHECKING:
    from mate_pipelines.backfill.page_runtime import BackfillRuntime


class WindowExecutionError(RuntimeError):
    """제한 초과나 페이지 계약 변동은 부분 전달을 전체 성공으로 바꾸지 않는다."""


@dataclass(frozen=True, slots=True)
class WindowExecutionLimits:
    """Backend의 Run 증거 상한보다 작거나 같은 실행 총량을 호출자가 정한다."""

    max_total_pages: int
    max_total_items: int

    def __post_init__(self) -> None:
        """그룹별 상한과 별도로 전체 Run의 증거 조회 제한을 보존한다."""
        for value, maximum in ((self.max_total_pages, 60_000), (self.max_total_items, 100_000)):
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError("window execution limit exceeds Backend bounds")


@dataclass(frozen=True, slots=True)
class PreparedWindow:
    """Backend가 수락한 Run과 로컬 계획을 보존하며 원문·비밀값을 담지 않는다.

    호출자는 수집 전에 이 결과를 보유할 수 있다. Backend attempt의 영속 연결이나
    외부 입력의 진위 증명은 아니므로 임의 문맥 복원에 대한 신뢰 경계로 쓰지 않는다.
    """

    collection_run_id: int
    request_key: str
    attempt_key: str
    window: BackfillWindow
    groups: tuple[BackfillGroup, ...]
    page_size: int
    max_pages_per_group: int
    limits: WindowExecutionLimits


@dataclass(frozen=True, slots=True)
class GroupDelivery:
    """원문이나 개별 공고 식별자 대신 전달한 그룹의 페이지·건수만 보관한다."""

    group: BackfillGroup
    page_count: int
    total_count: int


@dataclass(frozen=True, slots=True)
class WindowDelivery:
    """모든 페이지 전달 결과이며 정규화·범위 완료 성공을 의미하지 않는다."""

    collection_run_id: int
    window_run_key: str
    groups: tuple[GroupDelivery, ...]


def _validate_window_inputs(
    *,
    plan: BackfillPlan,
    window: BackfillWindow,
    runtime: "BackfillRuntime",
    limits: WindowExecutionLimits,
    assert_claim_active: Callable[[], None],
) -> None:
    """준비·수집 모두 원래 조회 범위와 실행 상한을 외부 호출 전에 확인한다."""
    # DAG import는 순수 선언만 읽으며 HTTP·원천 의존성은 task 실행 때만 불러온다.
    from mate_pipelines.backfill.coverage import build_coverage_request

    build_coverage_request(plan, window)
    if not callable(assert_claim_active):
        raise ValueError("assert_claim_active callback is required")
    if plan.limits.max_pages_per_group > 10_000:
        raise ValueError("max_pages_per_group exceeds Backend bounds")
    if limits.max_total_pages < len(plan.groups):
        raise ValueError("page limit cannot cover the required first pages")
    if any(not isinstance(runtime.source_urls.get(group.source_operation), str)
           or not runtime.source_urls[group.source_operation] for group in plan.groups):
        raise ValueError("source URLs are required for every selected group")


def prepare_window(
    *,
    plan: BackfillPlan,
    window: BackfillWindow,
    runtime: "BackfillRuntime",
    limits: WindowExecutionLimits,
    assert_claim_active: Callable[[], None],
) -> PreparedWindow:
    """수집 전에 Run 생성과 저장 계획 확인을 끝내 실패 시에도 참조할 준비 문맥을 반환한다."""
    from mate_pipelines.backfill.coverage_client import create_coverage_run

    _validate_window_inputs(plan=plan, window=window, runtime=runtime, limits=limits,
                            assert_claim_active=assert_claim_active)
    assert_claim_active()
    response = create_coverage_run(
        runtime.backend_url("/internal/v1/nara/collection-runs"), plan=plan, window=window,
        operations=["BID_NOTICE_LIST"], timeout_seconds=runtime.backend_timeout_seconds,
        auth_token=runtime.auth_token,
    )
    return PreparedWindow(
        response["collectionRunId"], plan.request_key, plan.attempt_key, window, plan.groups,
        plan.page_size, plan.limits.max_pages_per_group, limits,
    )


def collect_prepared_window(
    prepared: PreparedWindow,
    *,
    plan: BackfillPlan,
    window: BackfillWindow,
    runtime: "BackfillRuntime",
    limits: WindowExecutionLimits,
    assert_claim_active: Callable[[], None],
) -> WindowDelivery:
    """준비 문맥과 같은 계획의 페이지를 수집하며 Run 생성이나 시도 변경을 하지 않는다.

    중간 실패는 그대로 전달한다. 호출자가 보유한 준비 문맥의 Run ID는 남지만,
    접수 페이지 조회·재개와 Backend attempt 연결은 별도 계약으로 구현해야 한다.
    """
    from mate_pipelines.backfill.page_runtime import sync_window_page

    _validate_window_inputs(plan=plan, window=window, runtime=runtime, limits=limits,
                            assert_claim_active=assert_claim_active)
    if (not isinstance(prepared, PreparedWindow)
            or type(prepared.collection_run_id) is not int or prepared.collection_run_id < 1
            or prepared.request_key != plan.request_key or prepared.attempt_key != plan.attempt_key
            or prepared.window != window or prepared.groups != plan.groups
            or prepared.page_size != plan.page_size
            or prepared.max_pages_per_group != plan.limits.max_pages_per_group or prepared.limits != limits):
        raise ValueError("prepared context does not match the original window plan")
    run_id = prepared.collection_run_id
    groups = []
    total_pages = total_items = 0
    for group in plan.groups:
        first = sync_window_page(
            plan=plan, window=window, group=group, page_no=1, collection_run_id=run_id,
            runtime=runtime, assert_claim_active=assert_claim_active,
        )
        count = first["totalCount"]
        try:
            pages = len(plan.page_numbers(count))
        except ValueError:
            raise WindowExecutionError("window group page limit exceeded") from None
        total_pages += pages
        total_items += count
        pending_first_pages = len(plan.groups) - len(groups) - 1
        if total_pages + pending_first_pages > limits.max_total_pages or total_items > limits.max_total_items:
            raise WindowExecutionError("window aggregate limit exceeded")
        groups.append(GroupDelivery(group, pages, count))
    for result in groups:
        for page_no in range(2, result.page_count + 1):
            current = sync_window_page(
                plan=plan, window=window, group=result.group, page_no=page_no, collection_run_id=run_id,
                runtime=runtime, assert_claim_active=assert_claim_active,
            )
            if current["totalCount"] != result.total_count:
                raise WindowExecutionError("window page total count changed")
    return WindowDelivery(run_id, window.run_key, tuple(groups))


def collect_window(
    *,
    plan: BackfillPlan,
    window: BackfillWindow,
    runtime: "BackfillRuntime",
    limits: WindowExecutionLimits,
    assert_claim_active: Callable[[], None],
) -> WindowDelivery:
    """기존 호출자는 같은 한 번의 호출로 준비와 수집을 순서대로 실행한다."""
    prepared = prepare_window(plan=plan, window=window, runtime=runtime, limits=limits,
                              assert_claim_active=assert_claim_active)
    return collect_prepared_window(prepared, plan=plan, window=window, runtime=runtime, limits=limits,
                                   assert_claim_active=assert_claim_active)


def finalize_window(
    delivery: WindowDelivery,
    *,
    plan: BackfillPlan,
    window: BackfillWindow,
    runtime: "BackfillRuntime",
    poll_number: int,
    max_polls: int,
    assert_claim_active: Callable[[], None],
) -> dict[str, object]:
    """호출자가 보존한 대기 횟수로 증거를 한 번 조회하고 검증됐을 때만 완료한다.

    PENDING 반환은 다음 조회 예약이 필요하다는 뜻이며 이 함수는 sleep·복구 요청을
    만들지 않는다. local claim 검사는 in-flight 요청의 Backend fencing을 대신하지 않는다.
    """
    from mate_pipelines.backfill.coverage_client import complete_coverage_operation, fetch_coverage_readiness

    if delivery.window_run_key != window.run_key or tuple(item.group for item in delivery.groups) != plan.groups:
        raise ValueError("delivery does not match the selected window and groups")
    assert_claim_active()
    ready = fetch_coverage_readiness(
        runtime.backend_url(f"/internal/v1/nara/collection-runs/{delivery.collection_run_id}/operations/BID_NOTICE_LIST/readiness"),
        collection_run_id=delivery.collection_run_id, plan=plan, window=window,
        poll_number=poll_number, max_polls=max_polls,
        timeout_seconds=runtime.backend_timeout_seconds, auth_token=runtime.auth_token,
    )
    if not ready:
        return {"collectionRunId": delivery.collection_run_id, "status": "PENDING"}
    assert_claim_active()
    complete_coverage_operation(
        runtime.backend_url(f"/internal/v1/nara/collection-runs/{delivery.collection_run_id}/operations/BID_NOTICE_LIST/complete"),
        collection_run_id=delivery.collection_run_id, plan=plan, window=window,
        timeout_seconds=runtime.backend_timeout_seconds, auth_token=runtime.auth_token,
    )
    return {"collectionRunId": delivery.collection_run_id, "status": "COMPLETED"}
