from math import ceil

import pendulum

from mate_pipelines.nara.client import fetch_industry_master_page
from mate_pipelines.nara.keys import SOURCE, build_industry_master_request_key, build_industry_sync_page_key


INDUSTRY_MASTER_OPERATION = "getIndstrytyBaseLawrgltInfoList"
INDUSTRY_MASTER_ENDPOINT_PATH = (
    "/internal/v1/nara/industry-master/source-payloads/ingest"
)
DEFAULT_INDUSTRY_MASTER_URL = (
    "https://apis.data.go.kr/1230000/ao/"
    "IndstrytyBaseLawrgltInfoService/getIndstrytyBaseLawrgltInfoList"
)
DEFAULT_INDUSTRY_MASTER_NUM_OF_ROWS = 999
KST = "Asia/Seoul"


class IndustryMasterPayloadError(RuntimeError):
    pass


def build_industry_master_request_metadata(
    snapshot_date: str,
    page_no: int,
    num_of_rows: int,
    response_type: str = "json",
) -> dict[str, object]:
    # backend에는 추적 가능한 요청 조건만 저장한다. serviceKey는 비밀값이므로 제외한다.
    return {
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
        "snapshotDate": snapshot_date,
    }


def _get_industry_master_response_body(payload_json: dict[str, object]) -> dict[str, object]:
    response = payload_json.get("response")
    if not isinstance(response, dict):
        raise IndustryMasterPayloadError("Nara industry payload does not contain response object")

    body = response.get("body")
    if not isinstance(body, dict):
        raise IndustryMasterPayloadError("Nara industry payload does not contain body object")

    return body


def get_industry_master_total_count(payload_json: dict[str, object]) -> int:
    body = _get_industry_master_response_body(payload_json)
    return int(body["totalCount"])


def get_industry_master_response_num_of_rows(payload_json: dict[str, object]) -> int:
    body = _get_industry_master_response_body(payload_json)
    return int(body["numOfRows"])


def validate_industry_master_num_of_rows(
    payload_json: dict[str, object],
    requested_num_of_rows: int,
) -> None:
    response_num_of_rows = get_industry_master_response_num_of_rows(payload_json)
    if response_num_of_rows != requested_num_of_rows:
        raise IndustryMasterPayloadError(
            "Nara industry API returned unexpected numOfRows "
            f"requested={requested_num_of_rows} actual={response_num_of_rows}"
        )


def build_remaining_industry_master_page_plans(
    collection_plan: dict[str, object],
    first_source_payload: dict[str, object],
) -> list[dict[str, object]]:
    # 첫 page 응답의 totalCount를 기준으로 오늘 필요한 page 수를 매번 계산한다.
    # 업종이 추가/삭제되어도 특정 총 건수를 코드에 고정하지 않는다.
    payload_json = first_source_payload["payloadJson"]
    if not isinstance(payload_json, dict):
        raise IndustryMasterPayloadError("Industry source payload does not contain payloadJson object")

    num_of_rows = int(collection_plan["numOfRows"])
    total_count = get_industry_master_total_count(payload_json)
    page_count = ceil(total_count / num_of_rows) if total_count > 0 else 0
    first_page_no = int(collection_plan["pageNo"])

    return [
        {
            "snapshotDate": collection_plan["snapshotDate"],
            "pageNo": page_no,
            "numOfRows": num_of_rows,
        }
        for page_no in range(first_page_no + 1, page_count + 1)
    ]


def collect_industry_master_source_payload(
    nara_base_url: str,
    service_key: str,
    snapshot_date: str,
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
    sync_run_id: int | None = None,
) -> dict[str, object]:
    """한 페이지 원문을 ingest body로 감싸며 FULL의 엄격 검산은 보존 뒤로 미룬다."""
    # FULL은 수집 전에 귀속을 검증하되 원문 metadata 검산은 Backend 보존 뒤에 한다.
    if sync_run_id is not None:
        build_industry_sync_page_key(sync_run_id, page_no)
    payload_json = fetch_industry_master_page(
        base_url=nara_base_url,
        service_key=service_key,
        page_no=page_no,
        num_of_rows=num_of_rows,
        timeout_seconds=timeout_seconds,
    )
    if sync_run_id is None:
        validate_industry_master_num_of_rows(payload_json, num_of_rows)

    request_key = build_industry_master_request_key(
        operation=INDUSTRY_MASTER_OPERATION,
        snapshot_date=snapshot_date,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )
    if sync_run_id is not None:
        request_key = build_industry_sync_page_key(sync_run_id, page_no)
    request_params = build_industry_master_request_metadata(
        snapshot_date=snapshot_date,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )

    return {
        **({"syncRunId": sync_run_id, "pageNo": page_no} if sync_run_id is not None else {}),
        "source": SOURCE,
        "operation": INDUSTRY_MASTER_OPERATION,
        "requestKey": request_key,
        "requestParams": request_params,
        "payloadJson": payload_json,
        "fetchedAt": pendulum.now(KST).to_iso8601_string(),
    }


def _metadata_integer(value, minimum=0):
    """원천의 정수 또는 십진 문자열 metadata만 허용하고 빈 값을 0으로 바꾸지 않는다."""
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or value < minimum:
        raise IndustryMasterPayloadError("Industry page metadata is invalid")
    return value


def validate_full_industry_page(source_payload, sync_run_id, page_no, num_of_rows, expected_total=None):
    """접수된 원문의 페이지·크기·총수·실제 item 수를 FULL 조건과 대조한다."""
    def check(condition):
        # 원문 값은 예외 메시지로 복사하지 않는다.
        if not condition:
            raise IndustryMasterPayloadError("Industry page metadata is invalid")

    payload = source_payload.get("payloadJson")
    check(isinstance(payload, dict))
    body = _get_industry_master_response_body(payload)
    params = source_payload.get("requestParams")
    check(isinstance(params, dict) and set(params) == {"pageNo", "numOfRows", "type", "snapshotDate"})
    check(source_payload.get("syncRunId") == sync_run_id and source_payload.get("pageNo") == page_no)
    check(_metadata_integer(params.get("pageNo"), 1) == page_no and params.get("type") == "json")
    check(_metadata_integer(params.get("numOfRows"), 1) == num_of_rows)
    check(_metadata_integer(body.get("pageNo"), 1) == page_no)
    check(_metadata_integer(body.get("numOfRows"), 1) == num_of_rows)
    total = _metadata_integer(body.get("totalCount"))
    check(expected_total is None or total == expected_total)
    pages = max(1, (total + num_of_rows - 1) // num_of_rows)
    check(1 <= page_no <= pages)
    check("items" in body)
    items = body["items"]
    # Backend parser도 수용하는 명시 배열만 빈 페이지 증거다. 누락/null/문자열은 거절한다.
    if isinstance(items, dict) and set(items) == {"item"}:
        items = items["item"]
        if isinstance(items, dict):
            items = [items]
    check(isinstance(items, list) and all(isinstance(item, dict) for item in items))
    check(len(items) == min(num_of_rows, max(0, total - (page_no - 1) * num_of_rows)))
    return {"totalCount": total, "numOfRows": num_of_rows, "expectedPageCount": pages}
