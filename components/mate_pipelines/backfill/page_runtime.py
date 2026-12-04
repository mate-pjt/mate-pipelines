"""백필 페이지 원문은 기존 원천·Backend 전송 경계에서만 다룬다."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from mate_pipelines.backend.client import post_source_payload_to_backend
from mate_pipelines.backfill.planning import BackfillGroup, BackfillPlan, BackfillWindow
from mate_pipelines.bid_notice_enrichment.page_lifecycle import sync_paginated_page
from mate_pipelines.nara.bid_notice_collection import collect_bid_notice_page_source_payload
from mate_pipelines.nara.bid_notice_sources import BID_NOTICE_SOURCE_CONFIGS
from mate_pipelines.nara.payloads import BidNoticePayloadError


def _non_negative_count(value: object) -> int:
    """Backend와 같은 정수·숫자 문자열 범위를 길이 확인 후 읽어 과도한 숫자 연산을 막는다."""
    if type(value) is int and 0 <= value <= 2_147_483_647:
        return value
    if isinstance(value, str) and 1 <= len(value) <= 10:
        canonical = value == "0" or ("1" <= value[0] <= "9" and all("0" <= char <= "9" for char in value))
        if canonical and (len(value) < 10 or value <= "2147483647"):
            return int(value)
    raise BidNoticePayloadError("Backfill totalCount must be a bounded non-negative integer")


def _empty_no_data(value: object) -> bool:
    """명시적인 03에서만 Backend가 허용하는 생략·null·빈 표현을 받아들인다."""
    return value is None or value == "" or (isinstance(value, (dict, list)) and not value)


def get_backfill_total_count(payload_json: dict[str, object]) -> int:
    """원문을 바꾸지 않고 페이지 수만 읽으며 03의 양수 건수·행 모순은 거절한다.

    호출자는 이 검사를 원문 전달 뒤에 실행한다. 00은 totalCount가 필수이고,
    03만 본문·건수 생략을 0건으로 해석하며 이 해석을 원문에 써 넣지 않는다.
    """
    response = payload_json.get("response")
    if not isinstance(response, dict) or not isinstance(response.get("header"), dict):
        raise BidNoticePayloadError("Backfill source response envelope is invalid")
    code = response["header"].get("resultCode")
    body = response.get("body")
    if code == "03":
        if not isinstance(body, dict):
            if _empty_no_data(body):
                return 0
            raise BidNoticePayloadError("Backfill no-data response body is invalid")
        total = 0 if body.get("totalCount") is None else _non_negative_count(body["totalCount"])
        items = body.get("items")
        empty_items = _empty_no_data(items) or (
            isinstance(items, dict) and (
                items.get("item") == "" or isinstance(items.get("item"), list) and not items["item"]
            )
        )
        if total != 0 or not empty_items:
            raise BidNoticePayloadError("Backfill no-data response contradicts count or rows")
        return 0
    if code != "00" or not isinstance(body, dict):
        raise BidNoticePayloadError("Backfill source response body is invalid")
    return _non_negative_count(body.get("totalCount"))


@dataclass(frozen=True, slots=True)
class BackfillRuntime:
    """호출자가 승인한 연결 설정을 주입하며 환경이나 사용자 target에서 URL을 읽지 않는다."""

    backend_base_url: str
    source_urls: Mapping[str, str]
    service_key: str = field(repr=False)
    auth_token: str | None = field(default=None, repr=False)
    source_timeout_seconds: int = 10
    backend_timeout_seconds: int = 10

    def __post_init__(self) -> None:
        """무한 대기나 누락된 연결 설정으로 실행을 시작하지 않는다."""
        for value in (self.source_timeout_seconds, self.backend_timeout_seconds):
            if type(value) is not int or value < 1:
                raise ValueError("HTTP timeout must be a positive integer")
        if not isinstance(self.backend_base_url, str) or not self.backend_base_url:
            raise ValueError("backend_base_url is required")
        if not isinstance(self.service_key, str) or not self.service_key:
            raise ValueError("service_key is required")

    def backend_url(self, path: str) -> str:
        return f"{self.backend_base_url.rstrip('/')}/{path.lstrip('/')}"


def sync_window_page(
    *,
    plan: BackfillPlan,
    window: BackfillWindow,
    group: BackfillGroup,
    page_no: int,
    collection_run_id: int,
    runtime: BackfillRuntime,
    assert_claim_active: Callable[[], None],
    range_ownership: dict[str, str] | None = None,
    collect_with_retry: Callable[[Callable[[], dict]], dict] | None = None,
) -> dict[str, int]:
    """한 페이지를 그대로 전달한 뒤 작은 건수만 반환하며 재시도 키를 바꾸지 않는다.

    기존 원천 client가 반환 전 거절하는 HTTP·JSON·header 오류 원문은 여기서
    접근할 수 없다. 반환된 00/03 JSON은 body 검증 전 Backend에 보존한다.
    claim 확인은 로컬 중단 검사이며 이미 전송 중인 요청을 취소하지 못한다.
    """
    request_key = plan.page_key(window, group, page_no)
    if type(collection_run_id) is not int or collection_run_id < 1:
        raise ValueError("collection_run_id must be a positive integer")
    source = next(source for source in BID_NOTICE_SOURCE_CONFIGS if source.source_operation == group.source_operation)
    source_url = runtime.source_urls.get(group.source_operation)
    if not isinstance(source_url, str) or not source_url:
        raise ValueError("source URL is required for the selected group")
    collection_plan = {
        "queryWindow": window.source_window(), "businessType": source.business_type.value,
        "inqryDiv": {"REGISTERED_AT": "1", "CHANGED_AT": "3"}[group.query_type],
        "pageNo": page_no, "numOfRows": plan.page_size,
        "collectionRunId": collection_run_id, "collectionOperation": "BID_NOTICE_LIST",
    }

    def collect(page: dict[str, object]) -> dict[str, object]:
        """기존 원천 수집기를 호출하고 원문 변경 없이 전달 봉투의 멱등 키만 고정한다."""
        assert_claim_active()
        def fetch() -> dict:
            """원천 호출만 재시도 경계에 넣고 Backend 접수는 포함하지 않는다."""
            return collect_bid_notice_page_source_payload(
                page, source_config=source, nara_base_url=source_url, service_key=runtime.service_key,
                timeout_seconds=runtime.source_timeout_seconds,
            )
        source_payload = collect_with_retry(fetch) if collect_with_retry else fetch()
        return {**source_payload, "requestKey": request_key}

    def deliver(payload: dict[str, object]) -> dict[str, object]:
        """원문을 Backend에 직접 전달하며 요청 실패 시 같은 페이지 키로 재시도하게 한다."""
        assert_claim_active()
        if range_ownership is not None:
            payload = {**payload, "rangeOwnership": dict(range_ownership)}
        return post_source_payload_to_backend(
            runtime.backend_url("/internal/v1/nara/source-payloads"), payload,
            timeout_seconds=runtime.backend_timeout_seconds, auth_token=runtime.auth_token,
        )

    return sync_paginated_page(
        collection_plan, collect_source_payload=collect, deliver_source_payload=deliver,
        get_total_count=get_backfill_total_count,
    )
