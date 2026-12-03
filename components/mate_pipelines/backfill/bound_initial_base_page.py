"""초기 BASE/A의 target 하나와 완전한 원문 하나를 같은 owner로 연결한다."""

from mate_pipelines.backfill.bound_contract import number, require
from mate_pipelines.backfill.bound_detail_client import stage_identity
from mate_pipelines.backfill.bound_target_pages import post_bound_source_payload
from mate_pipelines.nara.base_amount_payloads import (
    collect_automatic_base_amount_source_payload,
    get_base_amount_total_count,
)
from mate_pipelines.nara.client import count_nara_response_items


def collect_bound_initial_base_page(*, context, runtime, target, assert_claim_active, collect_with_retry):
    """기존 collector를 재사용하되 초기 선택을 재확인 시각으로 위장하거나 부분 페이지를 먼저 게시하지 않는다."""
    stage_identity(context, "BASE_AMOUNT")
    require(target["selectionOrigin"] == "INITIAL" and target["nextCheckAt"] is None)
    number(target["targetId"])
    number(target["bidNoticeId"])
    base_url = runtime.source_urls.get("BASE_AMOUNT:" + target["businessType"])
    a_url = runtime.source_urls.get("A_VALUE")
    require(type(base_url) is str and bool(base_url) and type(a_url) is str and bool(a_url))

    def fetch():
        """재시도마다 lease를 확인하고 서버가 고정한 단일 requestKey만 사용한다."""
        assert_claim_active()
        return collect_automatic_base_amount_source_payload(base_amount_url=base_url,
            bid_price_calculation_a_url=a_url, service_key=runtime.service_key,
            bid_ntce_no=target["bidNoticeNo"], bid_ntce_ord=target["bidNoticeOrder"],
            business_type=target["businessType"], target_type=target["sourceOperation"],
            page_no=1, num_of_rows=context.plan.page_size, timeout_seconds=10,
            request_key=target["requestKey"], collection_run_id=context.claim.run_id,
            bid_notice_id=target["bidNoticeId"], next_check_at=None)

    payload = collect_with_retry(fetch)
    total = get_base_amount_total_count(payload["payload"])
    require(total <= context.plan.page_size and count_nara_response_items(payload["payload"]) == total)
    # 단건 target은 raw와 1:1이다. 추가 page가 필요하면 접수 전에 닫고 새 page key를 만들지 않는다.
    return post_bound_source_payload(context=context, runtime=runtime, operation="BASE_AMOUNT",
        payload=payload, assert_claim_active=assert_claim_active)
