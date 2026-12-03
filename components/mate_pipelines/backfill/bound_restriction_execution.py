"""동결된 목록의 면허·지역 페이지만 접수하고 단계 성공 판단은 Backend에 남긴다."""

from mate_pipelines.backfill.bound_contract import number, require
from mate_pipelines.backfill.bound_detail_client import stage_identity
from mate_pipelines.backfill.bound_detail_pages import sync_bound_restriction_page


class RegionChangedScopeUnsupported(RuntimeError):
    """변경일 목록을 등록일 지역 조회로 바꿔 정상 빈 결과를 만들지 않는다."""


def collect_bound_restrictions(*, context, runtime, operation, notices,
                               assert_claim_active, collect_with_retry):
    """명시된 단건 또는 등록일 묶음을 유한 페이지로 접수하며 실패·미응답을 빈값으로 바꾸지 않는다."""
    stage_identity(context, operation)
    require(operation in {"LICENSE_LIMIT", "PARTICIPATION_REGION"} and type(notices) is list
            and len(notices) <= context.limits.max_total_items)
    if operation == "PARTICIPATION_REGION" and any(
        group.query_type != "REGISTERED_AT" for group in context.plan.groups
    ):
        raise RegionChangedScopeUnsupported("REGION_CHANGED_SCOPE_UNSUPPORTED")
    if not notices:
        return {"pageCount": 0, "totalCount": 0}
    if operation == "LICENSE_LIMIT":
        plans = []
        seen = set()
        for notice in notices:
            number(notice["bidNoticeId"])
            key = (notice["bidNtceNo"], notice["bidNtceOrd"])
            require(key not in seen)
            seen.add(key)
            plans.append({"requestScope": "BID_NOTICE", "bidNtceNo": key[0], "bidNtceOrd": key[1]})
    else:
        # 기존 지역 endpoint는 업무별 인자가 없는 통합 조회다. 같은 window를 업무마다 반복하지 않는다.
        plans = [{"requestScope": "WINDOW", "queryWindow": context.window.source_window(), "inqryDiv": "1"}]
    pages = total_items = 0
    for plan in plans:
        page_no, page_count, total = 1, 1, None
        while page_no <= page_count:
            require(pages < context.limits.max_total_pages)
            assert_claim_active()
            result = sync_bound_restriction_page(context=context, runtime=runtime, operation=operation,
                collection_plan={**plan, "pageNo": page_no, "numOfRows": context.plan.page_size},
                assert_claim_active=assert_claim_active, collect_with_retry=collect_with_retry)
            current = result.get("totalCount")
            require(
                result.get("pageNo") == page_no
                and type(current) is int
                and 0 <= current <= context.limits.max_total_items
            )
            if total is None:
                total = current
                total_items += total
                require(total_items <= context.limits.max_total_items)
                page_count = len(context.plan.page_numbers(total))
                require(pages + page_count <= context.limits.max_total_pages)
            else:
                require(current == total)
            pages += 1
            page_no += 1
    return {"pageCount": pages, "totalCount": total_items}
