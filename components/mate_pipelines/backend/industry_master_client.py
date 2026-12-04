"""업종 FULL 회차의 transport와 엄격한 wire 검증만 소유한다."""

import requests

from mate_pipelines.backend.client import (
    BackendRemoteError,
    _build_json_headers,
    _request_backend_json,
)
from mate_pipelines.nara.industry_payloads import INDUSTRY_MASTER_OPERATION

SYNC_RUN_PATH = "/internal/v1/nara/industry-master/sync-runs"
PAGE_COUNTS = (
    "sourcePayloadCount", "missingPageCount", "pendingPayloadCount",
    "processedPayloadCount", "partiallyProcessedPayloadCount", "failedPayloadCount",
)
FINAL_COUNTS = (
    "finalUnresolvedItemCount", "finalDeferredRelationItemCount", "resolvedNameCount",
    "addedRelationCount", "updatedRelationCount", "deactivatedRelationCount",
)
INGEST_COUNTS = (
    "receivedItemCount", "processedItemCount", "failedItemCount",
    "insertedCount", "updatedCount", "skippedCount",
)
RUN_PUBLICATION_STATUSES = {
    "INCOMPLETE": "WAITING_FOR_RUN",
    "BLOCKED": "BLOCKED",
    "PARTIALLY_APPLIED": "PARTIALLY_COMMITTED",
    "APPLIED": "COMMITTED",
}


class IndustrySyncContractError(BackendRemoteError):
    """원문이나 응답 자유문을 포함하지 않는 업종 계약 오류다."""


def require(condition: bool) -> None:
    """계약 위반은 외부 값을 예외에 노출하지 않고 영구 실패로 만든다."""
    if not condition:
        raise IndustrySyncContractError("Industry sync contract is invalid")


def integer(value, minimum=0) -> int:
    """JSON 정수만 허용하여 boolean·문자열 수치의 성공 오인을 막는다."""
    require(type(value) is int and value >= minimum)
    return value


def _enum(value, choices) -> str:
    """허용된 상태만 반환하고 알 수 없는 값을 로그로 보내지 않는다."""
    require(type(value) is str and value in choices)
    return value


def _request(method, url, *, timeout_seconds=10, auth_token=None, body=None):
    """공통 bounded HTTP와 인증을 재사용하되 엄격한 성공 envelope만 연다."""
    require(type(timeout_seconds) is int and 1 <= timeout_seconds <= 30)
    options = {} if body is None else {"json": body}
    envelope = _request_backend_json(
        method, url, IndustrySyncContractError,
        timeout_seconds=timeout_seconds, headers=_build_json_headers(auth_token),
        max_response_bytes=1024 * 1024, expected_success_status=200, **options,
    )
    require(envelope.get("isSuccess") is True and type(envelope.get("data")) is dict)
    return envelope["data"]


def register_sync_run(endpoint_url, producer_run_key, num_of_rows, **options):
    """동일 실제 실행의 FULL 조건을 등록하고 고정 baseline을 반환한다."""
    require(type(producer_run_key) is str and 1 <= len(producer_run_key) <= 200)
    require(integer(num_of_rows, 1) <= 999)
    body = {
        "producerRunKey": producer_run_key, "scope": "FULL", "firstPageNo": 1,
        "numOfRows": num_of_rows, "source": "NARA", "operation": INDUSTRY_MASTER_OPERATION,
        "requestParams": {"type": "json"},
    }
    data = _request(requests.post, endpoint_url, body=body, **options)
    require(data.get("producerRunKey") == producer_run_key)
    require("previousAppliedRunId" in data)
    previous = data["previousAppliedRunId"]
    return {
        "syncRunId": integer(data.get("syncRunId"), 1),
        "producerRunKey": producer_run_key,
        "previousAppliedRunId": None if previous is None else integer(previous, 1),
    }


def ingest_page(endpoint_url, payload, **options):
    """불변 원문 body를 그대로 보내고 귀속·접수 상태의 안전한 필드만 남긴다."""
    run_id = integer(payload.get("syncRunId"), 1)
    page_no = integer(payload.get("pageNo"), 1)
    data = _request(requests.post, endpoint_url, body=payload, **options)
    require(integer(data.get("syncRunId"), 1) == run_id)
    require(integer(data.get("pageNo"), 1) == page_no)
    require(data.get("requestKey") == payload.get("requestKey"))
    require(type(data.get("duplicate")) is bool)
    return {
        "syncRunId": run_id,
        "pageNo": page_no,
        "sourcePayloadId": integer(data.get("sourcePayloadId"), 1),
        "processingJobId": integer(data.get("processingJobId"), 1),
        "requestKey": payload["requestKey"],
        "duplicate": data["duplicate"],
        "status": _enum(data.get("status"), {"RECEIVED", "PROCESSED", "PARTIALLY_PROCESSED"}),
        "relationPublicationStatus": _enum(
            data.get("relationPublicationStatus"), {"WAITING_FOR_RUN", "COMMITTED", "PARTIALLY_COMMITTED"}
        ),
        **{name: integer(data.get(name)) for name in INGEST_COUNTS},
    }


def _validate_publication(result):
    """게시 전 null 의미와 전체·부분 게시 증거를 구분해 모순된 성공을 거절한다."""
    status = result["runStatus"]
    require(result["relationPublicationStatus"] == RUN_PUBLICATION_STATUSES[status])
    accepted = result.get("acceptedRelationPairCount")
    if status == "INCOMPLETE":
        require(all(result[name] is None for name in FINAL_COUNTS) and accepted is None)
        return
    if status == "BLOCKED":
        require(all(result[name] is None for name in (
            "addedRelationCount", "updatedRelationCount", "deactivatedRelationCount",
        )))
        return

    require(result["totalCount"] is not None and result["totalCount"] > 0)
    require(all(result[name] is not None for name in FINAL_COUNTS))
    require(all(result[name] == 0 for name in (
        "missingPageCount", "pendingPayloadCount", "failedPayloadCount", "finalUnresolvedItemCount",
    )))
    require(result["finalDeferredRelationItemCount"] <= result["totalCount"])
    if status == "PARTIALLY_APPLIED":
        require(accepted is not None and accepted > 0)
        require(result["finalDeferredRelationItemCount"] > 0 and result["deactivatedRelationCount"] == 0)
    else:
        require(result["finalDeferredRelationItemCount"] == 0)
    # 정상 pair 수는 item/token 수와 단위가 다르며, 같은 pair 단위인 변경 수만 제한한다.
    if accepted is not None:
        require(result["addedRelationCount"] + result["updatedRelationCount"] <= accepted)


def validate_run_state(data, sync_run_id, producer_run_key):
    """조회·완료의 상태와 집계를 검산하고 구 Backend의 accepted 필드 부재를 보존한다."""
    require(integer(data.get("syncRunId"), 1) == integer(sync_run_id, 1))
    require(data.get("producerRunKey") == producer_run_key)
    result = {
        "syncRunId": sync_run_id, "producerRunKey": producer_run_key,
        "runRevision": integer(data.get("runRevision")),
        "runStatus": _enum(data.get("runStatus"), RUN_PUBLICATION_STATUSES),
        "relationPublicationStatus": _enum(data.get("relationPublicationStatus"), RUN_PUBLICATION_STATUSES.values()),
    }
    for name in ("totalCount", "expectedPageCount", *PAGE_COUNTS, *FINAL_COUNTS):
        require(name in data)
        nullable = name in ("totalCount", "expectedPageCount", "missingPageCount", *FINAL_COUNTS)
        result[name] = (
            None if nullable and data[name] is None else integer(data[name], 1 if name == "expectedPageCount" else 0)
        )
    if "acceptedRelationPairCount" in data:
        accepted = data["acceptedRelationPairCount"]
        result["acceptedRelationPairCount"] = None if accepted is None else integer(accepted)
    require(
        sum(
            result[name]
            for name in (
                "pendingPayloadCount",
                "processedPayloadCount",
                "partiallyProcessedPayloadCount",
                "failedPayloadCount",
            )
        )
        == result["sourcePayloadCount"]
    )
    initial = result["totalCount"] is None
    require(all((result[name] is None) == initial for name in ("expectedPageCount", "missingPageCount")))
    if initial:
        require(result["sourcePayloadCount"] == 0)
    else:
        require(result["expectedPageCount"] - result["sourcePayloadCount"] == result["missingPageCount"])
    _validate_publication(result)
    return result


def fetch_sync_run(endpoint_url, sync_run_id, producer_run_key, **options):
    """한 회차의 일관된 snapshot을 읽고 임의 별칭 없는 DTO로 검증한다."""
    data = _request(requests.get, endpoint_url, **options)
    return validate_run_state(data, sync_run_id, producer_run_key)


def complete_sync_run(endpoint_url, sync_run_id, producer_run_key, expected_run_revision, **options):
    """고정된 revision 하나만 전송하며 재시도에서도 요청 의미를 바꾸지 않는다."""
    body = {"expectedRunRevision": integer(expected_run_revision)}
    data = _request(requests.post, endpoint_url, body=body, **options)
    return validate_run_state(data, sync_run_id, producer_run_key)
