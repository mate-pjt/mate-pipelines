"""기존 구매 대상의 직접 조회 원문과 페이지 키를 범위 owner로 전달한다."""

from mate_pipelines.backfill.bound_contract import require
from mate_pipelines.backfill.bound_lease import BoundExecutionStopped
from mate_pipelines.backfill.bound_target_pages import sync_bound_target_page
from mate_pipelines.nara.client import NaraApiError
from mate_pipelines.nara.purchase_item_payloads import (
    build_purchase_item_direct_source_payload,
    fetch_purchase_item_direct_payload_json,
    get_purchase_item_total_count,
)


class BoundPurchaseSourceFailure(RuntimeError):
    """Backend 전달 불명과 구분되는 최종 원천 실패만 나타낸다."""


def collect_bound_purchase_pages(*, context, runtime, target, lease, collect_with_retry):
    """기존 direct collector와 페이지 처리기를 사용하며 total 변화나 상한 초과는 성공으로 접지 않는다."""
    from mate_pipelines.backfill.bound_execution import SourceRetriesExhausted
    url = runtime.source_urls.get("PURCHASE_ITEM:" + target["businessType"])
    require(type(url) is str and bool(url))
    size = context.plan.page_size
    page_no, page_count, total = 1, 1, None
    while page_no <= page_count:
        def fetch(page_no=page_no):
            """동일 target·page 원천 재시도 전에 lease를 검산한다."""
            lease.check()
            return fetch_purchase_item_direct_payload_json(target=target, nara_base_url=url,
                service_key=runtime.service_key, page_no=page_no, num_of_rows=size, timeout_seconds=10)
        try:
            raw = collect_with_retry(fetch)
        except BoundExecutionStopped:
            raise
        except (NaraApiError, SourceRetriesExhausted):
            raise BoundPurchaseSourceFailure("Bound purchase source failed") from None
        current = get_purchase_item_total_count(raw)
        require(current <= context.limits.max_total_items)
        if total is None:
            total = current
            page_count = max(1, (total + size - 1) // size)
            require(page_count <= min(context.plan.limits.max_pages_per_group, context.limits.max_total_pages))
        else:
            require(current == total)
        payload = build_purchase_item_direct_source_payload(target=target, payload_json=raw,
            collection_mode="BACKFILL", collection_run_id=context.claim.run_id, page_no=page_no,
            target_page_count=page_count, num_of_rows=size)
        sync_bound_target_page(context=context, runtime=runtime, operation="PURCHASE_ITEM", page_no=page_no,
            collect_source_payload=lambda payload=payload: payload, get_total_count=get_purchase_item_total_count,
            assert_claim_active=lease.check)
        page_no += 1
    return {"pageCount": page_count, "totalCount": total}
