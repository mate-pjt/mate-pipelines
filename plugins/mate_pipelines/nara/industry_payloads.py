from math import ceil

import pendulum

from mate_pipelines.nara.client import fetch_industry_master_page
from mate_pipelines.nara.keys import SOURCE, build_industry_master_request_key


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
) -> dict[str, object]:
    # 한 page의 나라장터 업종 원문을 수집하고 backend ingest API body로 감싼다.
    # Airflow task 내부에서만 호출되어야 하며, DAG import 시점에는 외부 호출을 하지 않는다.
    payload_json = fetch_industry_master_page(
        base_url=nara_base_url,
        service_key=service_key,
        page_no=page_no,
        num_of_rows=num_of_rows,
        timeout_seconds=timeout_seconds,
    )
    validate_industry_master_num_of_rows(payload_json, num_of_rows)

    request_key = build_industry_master_request_key(
        operation=INDUSTRY_MASTER_OPERATION,
        snapshot_date=snapshot_date,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )
    request_params = build_industry_master_request_metadata(
        snapshot_date=snapshot_date,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )

    return {
        "source": SOURCE,
        "operation": INDUSTRY_MASTER_OPERATION,
        "requestKey": request_key,
        "requestParams": request_params,
        "payloadJson": payload_json,
        "fetchedAt": pendulum.now(KST).to_iso8601_string(),
    }
