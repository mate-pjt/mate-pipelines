"""기존 결과 target binding과 page key를 재사용하여 bound owner로 원문을 접수한다."""

from mate_pipelines.backfill.bound_contract import number, require
from mate_pipelines.backfill.bound_detail_client import stage_identity
from mate_pipelines.backfill.bound_lease import BoundExecutionStopped
from mate_pipelines.backfill.bound_target_pages import post_bound_source_payload
from mate_pipelines.bid_result.runtime import _build_ingest_payload, bid_result_total_count
from mate_pipelines.nara.bid_result_client import fetch_bid_result_execution_page, fetch_bid_result_notice_page
from mate_pipelines.nara.bid_result_sources import MAX_BID_RESULT_NUM_OF_ROWS, get_bid_result_source_config_by_operation
from mate_pipelines.nara.client import NaraApiError
from mate_pipelines.remote_errors import RemoteErrorType


class BoundResultSourceFailure(RuntimeError):
    """실패한 실제 페이지와 안전한 오류 분류를 보존하고 원문·URL·외부 예외 문자열은 전파하지 않는다."""

    def __init__(self, page_no, *, error_type=RemoteErrorType.UNKNOWN_REMOTE_ERROR, retryable=False):
        """실패한 페이지와 안전한 원천 분류만 저장하고 호출 예외의 메시지나 본문은 복사하지 않는다."""
        require(isinstance(error_type, RemoteErrorType) and type(retryable) is bool)
        super().__init__("Bound result source failed")
        self.page_no = page_no
        self.error_type = error_type
        self.retryable = retryable


def initial_summary_target(context, target):
    """INITIAL 응답 이름만 기존 NOTICE target 표현으로 연결하며 key·공고·선택 의미는 바꾸지 않는다."""
    require(target["selectionOrigin"] == "INITIAL" and target["nextCheckAt"] is None)
    return {**target, "collectionRunId": context.claim.run_id, "targetBinding": "NOTICE",
        "bidNtceNo": target["bidNoticeNo"], "bidNtceOrd": target["bidNoticeOrder"],
        "directRequestKey": target["requestKey"]}


def collect_bound_result_pages(*, context, runtime, target, assert_claim_active, collect_with_retry):
    """공식 source별 단건/결과 실행 collector와 기존 :page=N 키를 사용하며 total 변화는 실패로 보존한다."""
    from mate_pipelines.backfill.bound_execution import SourceRetriesExhausted
    stage_identity(context, "BID_RESULT")
    require(number(target["collectionRunId"]) == context.claim.run_id)
    number(target["targetId"])
    config = get_bid_result_source_config_by_operation(target["sourceOperation"])
    binding = target["targetBinding"]
    require(binding in {"NOTICE", "RESULT"})
    url = runtime.source_urls.get("BID_RESULT")
    require(type(url) is str and bool(url))
    size = min(context.plan.page_size, MAX_BID_RESULT_NUM_OF_ROWS)
    total, page_count, page_no = None, 1, 1
    while page_no <= page_count:
        def fetch(page_no=page_no):
            """같은 페이지의 원천 오류만 기존 bounded retry로 반복하고 전송 전에 owner를 확인한다."""
            assert_claim_active()
            common = {"purpose": config.purpose, "service_base_url": url, "service_key": runtime.service_key,
                "business_type": target["businessType"], "bid_ntce_no": target["bidNtceNo"],
                "page_no": page_no, "num_of_rows": size, "timeout_seconds": 10}
            if binding == "NOTICE":
                return fetch_bid_result_notice_page(**common)
            return fetch_bid_result_execution_page(**common, bid_ntce_ord=target["bidNtceOrd"],
                bid_clsfc_no=target["bidClsfcNo"], request_rbid_no=target["rbidNo"])

        try:
            fetched = collect_with_retry(fetch)
        except BoundExecutionStopped:
            raise
        except (NaraApiError, SourceRetriesExhausted) as error:
            raise BoundResultSourceFailure(page_no, error_type=error.error_type, retryable=error.retryable) from None
        current = bid_result_total_count(fetched.payload_json)
        require(0 <= current <= context.limits.max_total_items)
        if total is None:
            total = current
            page_count = max(1, (total + size - 1) // size)
            require(page_count <= min(context.plan.limits.max_pages_per_group, context.limits.max_total_pages))
        else:
            require(current == total)
        payload = _build_ingest_payload(target, fetched, page_no, page_count)
        post_bound_source_payload(context=context, runtime=runtime, operation="BID_RESULT",
            payload=payload, assert_claim_active=assert_claim_active)
        page_no += 1
    return {"pageCount": page_count, "totalCount": total}
