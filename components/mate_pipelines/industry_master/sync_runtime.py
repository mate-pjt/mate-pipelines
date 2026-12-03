"""업종 FULL 실행의 입력·원문 전달·완료 정책을 담당한다."""

import logging
from urllib.parse import urlsplit

import pendulum
from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.backend import industry_master_client as backend
from mate_pipelines.nara.industry_payloads import (
    DEFAULT_INDUSTRY_MASTER_NUM_OF_ROWS,
    DEFAULT_INDUSTRY_MASTER_URL,
    INDUSTRY_MASTER_ENDPOINT_PATH,
    INDUSTRY_MASTER_OPERATION,
    IndustryMasterPayloadError,
    collect_industry_master_source_payload,
    validate_full_industry_page,
)
from mate_pipelines.nara.keys import build_industry_producer_run_key, build_industry_sync_page_key
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
    log_pipeline_event,
)
from mate_pipelines.runtime_config import get_env, get_optional_env, get_required_env, join_url
from mate_pipelines.task_execution import execute_remote_call

KST = "Asia/Seoul"
LOGGER = get_pipeline_logger(__name__)


def _input_integer(value, name, minimum, maximum):
    """Task 입력과 환경의 십진 정수만 정규화하고 잘못된 값을 출력하지 않는다."""
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or not minimum <= value <= maximum:
        raise AirflowFailException(f"{name} is outside the supported integer range")
    return value


def _full_source_url():
    """추가 query가 FULL 범위를 축소하지 못하도록 등록과 수집 전에 거절한다."""
    url = get_env("NARA_INDUSTRY_MASTER_URL", DEFAULT_INDUSTRY_MASTER_URL)
    try:
        parts = urlsplit(url)
        valid = parts.scheme in {"https", "http"} and parts.hostname and not (
            parts.query or parts.fragment or parts.username or parts.password
        )
    except ValueError:
        valid = False
    if not valid:
        raise AirflowFailException("Industry FULL source URL is invalid")
    return url


def _backend_options():
    """기존 Backend 설정을 실행 시에만 읽고 새 호출 timeout을 30초로 제한한다."""
    return {
        "timeout_seconds": _input_integer(get_env("MATE_BACKEND_HTTP_TIMEOUT_SECONDS", "10"), "Backend timeout", 1, 30),
        "auth_token": get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
    }


def _backend_url(path):
    """기존 base URL에 고정 내부 경로만 붙이고 query·인증정보 혼입을 막는다."""
    base = get_required_env("MATE_BACKEND_BASE_URL")
    try:
        parts = urlsplit(base)
        valid = parts.scheme in {"https", "http"} and parts.hostname and not (
            parts.query or parts.fragment or parts.username or parts.password
        )
    except ValueError:
        valid = False
    if not valid:
        raise AirflowFailException("Industry Backend URL is invalid")
    return join_url(base, path)


def _call(action, event, request_key, page_no=None):
    """업종 호출을 기존 retry 분류와 안전한 구조화 로그 경계로 연결한다."""
    return execute_remote_call(
        action=action, logger=LOGGER, success_event_code=event,
        success_message=event.value.lower(),
        context=PipelineLogContext(operation=INDUSTRY_MASTER_OPERATION, request_key=request_key, page_no=page_no),
    )


def build_collection_plan(*, params, logical_date, dag_id=None, run_id=None):
    """실제 실행 identity와 page1부터 시작하는 고정 FULL 조건을 만든다."""
    if set(params) - {"snapshot_date", "page_no", "num_of_rows"}:
        raise AirflowFailException("Industry FULL parameters cannot contain filters")
    page_no = _input_integer(params.get("page_no"), "page_no", 1, 1)
    rows = params.get("num_of_rows")
    if rows == "":
        rows = get_env("NARA_INDUSTRY_MASTER_NUM_OF_ROWS", str(DEFAULT_INDUSTRY_MASTER_NUM_OF_ROWS))
    rows = _input_integer(rows, "num_of_rows", 1, 999)
    snapshot = params.get("snapshot_date")
    if isinstance(snapshot, str) and snapshot.strip():
        try:
            snapshot = pendulum.parse(snapshot.strip(), tz=KST).to_date_string()
        except (ValueError, TypeError):
            raise AirflowFailException("snapshot_date is invalid") from None
    elif logical_date is not None:
        snapshot = logical_date.in_timezone(KST).to_date_string()
    else:
        raise AirflowFailException("snapshot_date is required without logical_date")
    try:
        key = build_industry_producer_run_key(dag_id, run_id)
    except ValueError:
        raise AirflowFailException("Industry sync requires actual DAG and run identity") from None
    _full_source_url()
    return {"snapshotDate": snapshot, "pageNo": page_no, "numOfRows": rows, "producerRunKey": key}


def register_industry_sync_run(collection_plan):
    """수집 전에 FULL 회차를 등록하며 재시도에서도 같은 producer key를 보낸다."""
    _full_source_url()
    _input_integer(collection_plan.get("pageNo"), "page_no", 1, 1)
    result = _call(
        lambda: backend.register_sync_run(_backend_url(backend.SYNC_RUN_PATH),
            collection_plan["producerRunKey"], collection_plan["numOfRows"], **_backend_options()),
        PipelineEventCode.COLLECTION_RUN_CREATED, collection_plan["producerRunKey"],
    )
    return {**collection_plan, **result}


def collect_industry_master_page(collection_plan):
    """등록된 회차의 한 원문을 수집하고 post 재시도에서 재사용할 body를 반환한다."""
    run_id = backend.integer(collection_plan.get("syncRunId"), 1)
    page = backend.integer(collection_plan.get("pageNo"), 1)
    key = build_industry_sync_page_key(run_id, page)
    return _call(
        lambda: collect_industry_master_source_payload(
            nara_base_url=_full_source_url(),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            snapshot_date=collection_plan["snapshotDate"],
            page_no=page,
            num_of_rows=collection_plan["numOfRows"],
            sync_run_id=run_id,
            timeout_seconds=_input_integer(
                get_env("NARA_INDUSTRY_MASTER_HTTP_TIMEOUT_SECONDS", "10"), "Nara timeout", 1, 2147483647
            ),
        ),
        PipelineEventCode.SOURCE_PAGE_COLLECTED,
        key,
        page,
    )


def build_remaining_page_plans(collection_plan, first_receipt):
    """접수·metadata 검산을 통과한 첫 receipt로 같은 회차의 나머지 page를 만든다."""
    backend.require(first_receipt["syncRunId"] == collection_plan["syncRunId"] and first_receipt["pageNo"] == 1)
    backend.require(first_receipt["numOfRows"] == collection_plan["numOfRows"])
    # 기존 Airflow 한도를 목록 생성 전에 적용하며 FULL 페이지를 잘라 전달하지 않는다.
    from airflow.configuration import conf
    remaining_count = backend.integer(first_receipt["expectedPageCount"], 1) - 1
    if remaining_count > conf.getint("core", "max_map_length"):
        raise AirflowFailException("Industry FULL pages exceed Airflow max_map_length")
    return [
        {**collection_plan, "pageNo": page, "expectedTotalCount": first_receipt["totalCount"]}
        for page in range(2, first_receipt["expectedPageCount"] + 1)
    ]


def post_industry_source_payload(source_payload, collection_context, first_receipt=None):
    """원문을 먼저 보존한 뒤 metadata를 검산하고 다음 단계에는 receipt만 전달한다."""
    run_id = backend.integer(collection_context.get("syncRunId"), 1)
    page = backend.integer(source_payload.get("pageNo"), 1)
    key = build_industry_sync_page_key(run_id, page)
    backend.require(source_payload.get("syncRunId") == run_id and source_payload.get("requestKey") == key)
    backend.require(
        source_payload.get("source") == "NARA" and source_payload.get("operation") == INDUSTRY_MASTER_OPERATION
    )
    expected_total = None
    if first_receipt is not None:
        backend.require(first_receipt["syncRunId"] == run_id and first_receipt["pageNo"] == 1)
        expected_total = first_receipt["totalCount"]
    else:
        backend.require(page == 1)

    def deliver():
        """접수 성공 뒤 원문 metadata 불일치도 영구 실패로 남겨 조용한 누락을 막는다."""
        result = backend.ingest_page(_backend_url(INDUSTRY_MASTER_ENDPOINT_PATH), source_payload, **_backend_options())
        try:
            metadata = validate_full_industry_page(
                source_payload, run_id, page, collection_context["numOfRows"], expected_total,
            )
        except IndustryMasterPayloadError:
            raise backend.IndustrySyncContractError("Industry page metadata is invalid") from None
        return {name: result[name] for name in (
            "syncRunId", "pageNo", "sourcePayloadId", "processingJobId", "requestKey",
        )} | metadata

    return _call(deliver, PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED, key, page)


def _check_delivered_state(state, first_receipt):
    """첫 receipt와 대조하고 검산된 차단은 고정 사유로, 누락·실패는 계약 오류로 거절한다."""
    backend.require(state["syncRunId"] == first_receipt["syncRunId"])
    backend.require(state["totalCount"] == first_receipt["totalCount"])
    backend.require(state["expectedPageCount"] == first_receipt["expectedPageCount"])
    if state["runStatus"] == "BLOCKED":
        raise backend.IndustrySyncContractError("Industry sync run is blocked")
    backend.require(state["missingPageCount"] == 0 and state["failedPayloadCount"] == 0)
    return state


def fetch_industry_sync_readiness(collection_context, first_receipt):
    """전체 전송 뒤 처리 중이면 대기하고 terminal snapshot의 revision을 고정한다."""
    run_id = backend.integer(collection_context["syncRunId"], 1)

    def fetch():
        """한 GET의 검증된 집계만 사용하며 처리 중인 revision을 완료 입력으로 쓰지 않는다."""
        state = backend.fetch_sync_run(
            _backend_url(f"{backend.SYNC_RUN_PATH}/{run_id}"), run_id,
            collection_context["producerRunKey"], **_backend_options(),
        )
        return _check_delivered_state(state, first_receipt)

    state = _call(fetch, PipelineEventCode.PROCESSING_READINESS_CHECKED, f"industry-sync:{run_id}")
    if state["pendingPayloadCount"] > 0:
        return None
    return {"syncRunId": run_id, "expectedRunRevision": state["runRevision"]}


def complete_industry_sync_run(collection_context, first_receipt, readiness):
    """고정 revision으로 게시를 확인하고 전체·부분 결과와 보류 수를 안전하게 남긴다."""
    run_id = backend.integer(collection_context["syncRunId"], 1)
    backend.require(readiness["syncRunId"] == run_id)

    def complete():
        """검산된 게시 상태만 최소 결과로 바꾸고 더 처리할 항목 없는 INCOMPLETE는 실패시킨다."""
        state = backend.complete_sync_run(
            _backend_url(f"{backend.SYNC_RUN_PATH}/{run_id}/completion"), run_id,
            collection_context["producerRunKey"], readiness["expectedRunRevision"], **_backend_options(),
        )
        _check_delivered_state(state, first_receipt)
        outcomes = {"APPLIED": "FULL", "PARTIALLY_APPLIED": "PARTIAL"}
        if state["runStatus"] in outcomes:
            return {name: state[name] for name in (
                "syncRunId", "runStatus", "relationPublicationStatus", *backend.FINAL_COUNTS,
            )} | {"completionOutcome": outcomes[state["runStatus"]]}
        backend.require(state["totalCount"] > 0 and state["pendingPayloadCount"] > 0)
        return None

    result = _call(complete, PipelineEventCode.PROCESSING_READINESS_CHECKED, f"industry-sync:{run_id}")
    if result is not None:
        partial = result["completionOutcome"] == "PARTIAL"
        log_pipeline_event(
            LOGGER, PipelineEventCode.INDUSTRY_SYNC_COMPLETED,
            "industry_sync_partial" if partial else "industry_sync_full",
            context=PipelineLogContext(
                operation=INDUSTRY_MASTER_OPERATION, request_key=f"industry-sync:{run_id}",
                status=result["completionOutcome"],
                final_deferred_relation_item_count=result["finalDeferredRelationItemCount"],
            ),
            level=logging.WARNING if partial else logging.INFO,
        )
    return result
