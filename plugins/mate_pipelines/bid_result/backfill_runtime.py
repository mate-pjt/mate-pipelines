"""Manual WINDOW Backfill runtime for BID_RESULT opening summaries."""

from datetime import datetime, timedelta
from hashlib import sha256
from math import ceil

import pendulum
from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.backend.bid_result_client import BID_RESULT_OPERATION
from mate_pipelines.backend.client import create_collection_run
from mate_pipelines.bid_result.runtime import (
    airflow_max_map_length,
    bid_result_backend_auth_token,
    bid_result_backend_timeout,
    bid_result_backend_url,
    bid_result_total_count,
    post_bid_result_source_payload,
)
from mate_pipelines.nara.bid_notice_sources import BidNoticeBusinessType
from mate_pipelines.nara.bid_result_client import (
    BidResultFetchedPage,
    fetch_bid_result_window_page,
)
from mate_pipelines.nara.bid_result_sources import (
    BidResultSourcePurpose,
    get_bid_result_source_config,
    load_bid_result_client_settings,
)
from mate_pipelines.nara.client import count_nara_response_items
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
)
from mate_pipelines.runtime_config import get_required_env
from mate_pipelines.task_execution import execute_remote_call


KST = "Asia/Seoul"
UTC = "UTC"
COLLECTION_RUN_ENDPOINT = "/internal/v1/nara/collection-runs"
MAX_BACKFILL_WINDOW = timedelta(days=1)
BACKFILL_BUSINESS_TYPES = (
    BidNoticeBusinessType.CONSTRUCTION,
    BidNoticeBusinessType.GOODS,
    BidNoticeBusinessType.SERVICE,
)
LOGGER = get_pipeline_logger(__name__)


def _parse_window_boundary(value: object, name: str) -> pendulum.DateTime:
    if not isinstance(value, str) or not value or value != value.strip():
        raise AirflowFailException(f"{name} must be an offset-aware ISO-8601 datetime")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise AirflowFailException(
            f"{name} must be an offset-aware ISO-8601 datetime"
        ) from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise AirflowFailException(f"{name} must include a timezone offset")
    if parsed.second != 0 or parsed.microsecond != 0:
        raise AirflowFailException(f"{name} must be aligned to a minute boundary")
    return pendulum.instance(parsed).in_timezone(KST)


def build_manual_backfill_plan(
    params: dict[str, object],
    dag_run_id: str,
) -> dict[str, object]:
    """Validate one bounded manual Window and build its deterministic Run identity."""

    start = _parse_window_boundary(params.get("window_start"), "window_start")
    end = _parse_window_boundary(params.get("window_end"), "window_end")
    duration = end - start
    if duration <= timedelta(0) or duration > MAX_BACKFILL_WINDOW:
        raise AirflowFailException(
            "BID_RESULT Backfill window must be greater than zero and at most one day"
        )
    run_fingerprint = sha256(
        f"{dag_run_id}|{start.to_iso8601_string()}|{end.to_iso8601_string()}".encode()
    ).hexdigest()[:16]
    return {
        "collectionRunKey": (
            "NARA:BID_RESULT:BACKFILL:"
            f"{start.format('YYYYMMDDHHmm')}:"
            f"{end.format('YYYYMMDDHHmm')}:{run_fingerprint}"
        ),
        "collectionMode": "BACKFILL",
        "windowStart": start.to_iso8601_string(),
        "windowEnd": end.to_iso8601_string(),
        "queryWindow": {
            "inqryBgnDt": start.format("YYYYMMDDHHmm"),
            "inqryEndDt": end.format("YYYYMMDDHHmm"),
        },
    }


def create_backfill_collection_run(plan: dict[str, object]) -> dict[str, object]:
    response = execute_remote_call(
        action=lambda: create_collection_run(
            endpoint_url=bid_result_backend_url(COLLECTION_RUN_ENDPOINT),
            collection_run_key=str(plan["collectionRunKey"]),
            collection_mode="BACKFILL",
            window_start=str(plan["windowStart"]),
            window_end=str(plan["windowEnd"]),
            operations=[BID_RESULT_OPERATION],
            timeout_seconds=bid_result_backend_timeout(),
            auth_token=bid_result_backend_auth_token(),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_RUN_CREATED,
        success_message="bid_result_backfill_run_created",
        context=PipelineLogContext(
            operation=BID_RESULT_OPERATION,
            remote_system="MATE_BACKEND",
        ),
        success_context_builder=lambda result: PipelineLogContext(
            collection_run_id=int(result["collectionRunId"])
        ),
    )
    return {**plan, "collectionRunId": int(response["collectionRunId"])}


def build_window_first_page_plans(run: dict[str, object]) -> list[dict[str, object]]:
    query_window = run.get("queryWindow")
    if not isinstance(query_window, dict):
        raise AirflowFailException("BID_RESULT Backfill queryWindow is missing")
    settings = load_bid_result_client_settings()
    plans: list[dict[str, object]] = []
    for business_type in BACKFILL_BUSINESS_TYPES:
        config = get_bid_result_source_config(
            BidResultSourcePurpose.OPENING_SUMMARY,
            business_type,
        )
        plans.append(
            {
                "collectionRunId": int(run["collectionRunId"]),
                "businessType": business_type.value,
                "sourceOperation": config.source_operation,
                "queryWindow": dict(query_window),
                "pageNo": 1,
                "numOfRows": settings.num_of_rows,
            }
        )
    return plans


def _window_context(
    plan: dict[str, object],
    page_no: int,
    remote_system: str,
) -> PipelineLogContext:
    return PipelineLogContext(
        operation=BID_RESULT_OPERATION,
        remote_system=remote_system,
        collection_run_id=int(plan["collectionRunId"]),
        business_type=str(plan["businessType"]),
        page_no=page_no,
    )


def _fetch_window_page(
    plan: dict[str, object],
    page_no: int,
) -> BidResultFetchedPage:
    settings = load_bid_result_client_settings()
    query_window = plan.get("queryWindow")
    if not isinstance(query_window, dict):
        raise AirflowFailException("BID_RESULT Backfill queryWindow is missing")
    fetched = execute_remote_call(
        action=lambda: fetch_bid_result_window_page(
            service_base_url=settings.service_base_url,
            service_key=get_required_env("NARA_SERVICE_KEY"),
            business_type=str(plan["businessType"]),
            query_window=query_window,
            page_no=page_no,
            num_of_rows=int(plan["numOfRows"]),
            timeout_seconds=settings.timeout_seconds,
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
        success_message="bid_result_backfill_page_collected",
        context=_window_context(plan, page_no, "NARA"),
        success_context_builder=lambda page: PipelineLogContext(
            item_count=count_nara_response_items(page.payload_json)
        ),
    )
    if (
        fetched.source_operation != plan["sourceOperation"]
        or fetched.business_type.value != plan["businessType"]
    ):
        raise AirflowFailException("BID_RESULT WINDOW source mapping is inconsistent")
    return fetched


def _window_request_key(plan: dict[str, object], page_no: int) -> str:
    query_window = plan["queryWindow"]
    if not isinstance(query_window, dict):
        raise AirflowFailException("BID_RESULT Backfill queryWindow is missing")
    return (
        "NARA:BID_RESULT:"
        f"run={int(plan['collectionRunId'])}:"
        "scope=WINDOW:"
        f"businessType={plan['businessType']}:"
        f"sourceOperation={plan['sourceOperation']}:"
        f"window={query_window['inqryBgnDt']}-{query_window['inqryEndDt']}:"
        f"page={page_no}"
    )


def _post_window_page(
    plan: dict[str, object],
    fetched: BidResultFetchedPage,
    page_no: int,
) -> None:
    request_payload = {
        "source": "NARA",
        "sourceOperation": fetched.source_operation,
        "requestScope": "WINDOW",
        "businessType": fetched.business_type.value,
        "requestKey": _window_request_key(plan, page_no),
        "requestParams": dict(fetched.request_params),
        "payloadJson": fetched.payload_json,
        "fetchedAt": pendulum.now(UTC).to_iso8601_string(),
        "collectionRunId": int(plan["collectionRunId"]),
        "collectionOperation": BID_RESULT_OPERATION,
        "pageNo": page_no,
    }
    post_bid_result_source_payload(
        request_payload,
        context=_window_context(plan, page_no, "MATE_BACKEND"),
    )


def sync_window_first_page(plan: dict[str, object]) -> dict[str, object]:
    fetched = _fetch_window_page(plan, 1)
    # 장애 원문을 잃지 않도록 Backend 접수 성공 뒤에 pagination을 검증한다.
    _post_window_page(plan, fetched, 1)
    total_count = bid_result_total_count(fetched.payload_json)
    page_count = max(1, ceil(total_count / int(plan["numOfRows"])))
    return {
        **plan,
        "totalCount": total_count,
        "pageCount": page_count,
    }


def build_remaining_window_page_plans(
    first_page_summaries: list[dict[str, object]],
) -> list[dict[str, object]]:
    if len(first_page_summaries) != len(BACKFILL_BUSINESS_TYPES):
        raise AirflowFailException("BID_RESULT WINDOW first-page summaries are incomplete")
    identities = {
        (str(summary["businessType"]), str(summary["sourceOperation"]))
        for summary in first_page_summaries
    }
    if len(identities) != len(BACKFILL_BUSINESS_TYPES):
        raise AirflowFailException("BID_RESULT WINDOW first-page summaries are duplicated")

    remaining: list[dict[str, object]] = []
    for summary in first_page_summaries:
        page_count = summary.get("pageCount")
        if (
            isinstance(page_count, bool)
            or not isinstance(page_count, int)
            or page_count < 1
        ):
            raise AirflowFailException("BID_RESULT WINDOW pageCount must be positive")
        for page_no in range(2, page_count + 1):
            remaining.append({**summary, "pageNo": page_no})
    if len(remaining) > airflow_max_map_length():
        raise AirflowFailException(
            "BID_RESULT WINDOW pages exceed Airflow max_map_length"
        )
    return remaining


def sync_window_remaining_page(plan: dict[str, object]) -> None:
    page_no = int(plan["pageNo"])
    fetched = _fetch_window_page(plan, page_no)
    # 후속 page도 원문 증거를 먼저 보존하고 첫 page의 pagination과 대조한다.
    _post_window_page(plan, fetched, page_no)
    if bid_result_total_count(fetched.payload_json) != int(plan["totalCount"]):
        raise AirflowFailException(
            "Nara BID_RESULT WINDOW totalCount changed between pages"
        )
