"""나라장터 참가가능지역 원문을 Mate Backend 수집 계약으로 변환한다.

이 모듈은 지역명을 해석하거나 Mate 도메인 테이블을 직접 갱신하지 않는다.
Airflow는 재현 가능한 요청 정보와 나라장터 원문을 보존해서 Backend로 전달하고,
지역 정규화와 공고-지역 관계 저장은 Backend가 담당한다.
"""

from math import ceil

import pendulum

from mate_pipelines.nara.client import (
    InqryDiv,
    fetch_participation_region_window_page,
    is_nara_no_data_response,
)
from mate_pipelines.nara.keys import SOURCE, build_request_key


PARTICIPATION_REGION_OPERATION = "getBidPblancListInfoPrtcptPsblRgn"
PARTICIPATION_REGION_ENDPOINT_PATH = (
    "/internal/v1/nara/bid-notice-participation-regions/source-payloads"
)
DEFAULT_PARTICIPATION_REGION_URL = (
    "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
    "getBidPblancListInfoPrtcptPsblRgn"
)
DEFAULT_PARTICIPATION_REGION_NUM_OF_ROWS = 999
KST = "Asia/Seoul"
WINDOW_REQUEST_SCOPE = "WINDOW"


class ParticipationRegionPayloadError(RuntimeError):
    """나라장터 응답 또는 내부 수집 계획이 약속한 구조와 다를 때 발생한다."""

    pass


class ParticipationRegionTotalCountError(ParticipationRegionPayloadError):
    """페이지 계산의 기준인 totalCount가 올바른 정수가 아닐 때 발생한다."""

    pass


def build_participation_region_window_request_metadata(
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = InqryDiv.REGISTERED_AT,
    response_type: str = "json",
) -> dict[str, object]:
    """Backend가 원본 요청을 추적할 수 있는 공개 가능한 조건만 만든다.

    인증정보인 ``serviceKey``는 나라장터 HTTP 요청에는 필요하지만, 원본 저장용
    metadata에는 필요하지 않으므로 의도적으로 제외한다.
    """
    return {
        "inqryDiv": inqry_div.value,
        "inqryBgnDt": query_window["inqryBgnDt"],
        "inqryEndDt": query_window["inqryEndDt"],
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def _get_participation_region_response_body(
    payload_json: dict[str, object],
) -> dict[str, object]:
    """나라장터 공통 응답 구조인 response.body를 엄격하게 꺼낸다."""
    response = payload_json.get("response")
    if not isinstance(response, dict):
        raise ParticipationRegionPayloadError(
            "Nara participation-region payload does not contain response object"
        )

    body = response.get("body")
    if not isinstance(body, dict):
        raise ParticipationRegionPayloadError(
            "Nara participation-region payload does not contain body object"
        )

    return body


def get_participation_region_total_count(
    payload_json: dict[str, object],
) -> int:
    """응답 건수를 검증해 페이지 계산에 사용할 안전한 정수로 반환한다.

    나라장터의 데이터 없음 코드(03)는 오류가 아니라 정상 0건이다. 그 외에는
    bool, 문자열, 소수, 음수를 허용하지 않아 잘못된 페이지 계획 생성을 막는다.
    """
    if is_nara_no_data_response(payload_json):
        return 0

    body = _get_participation_region_response_body(payload_json)
    total_count = body.get("totalCount")
    if (
        not isinstance(total_count, int)
        or isinstance(total_count, bool)
        or total_count < 0
    ):
        raise ParticipationRegionTotalCountError(
            "Nara participation-region totalCount must be a non-negative integer"
        )

    return total_count


def _required_int(
    payload: dict[str, object],
    field_name: str,
    *,
    minimum: int,
) -> int:
    """Task 사이에서 전달된 계획 값이 최소값 이상의 실제 int인지 확인한다."""
    value = payload.get(field_name)
    if not isinstance(value, int) or isinstance(value, bool) or value < minimum:
        raise ParticipationRegionPayloadError(
            f"{field_name} must be an integer greater than or equal to {minimum}"
        )

    return value


def build_remaining_participation_region_page_plans(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    """첫 페이지 결과를 기준으로 2페이지 이후의 동적 Task 입력을 만든다.

    첫 페이지에서 실제 ``totalCount``를 확인해야 전체 페이지 수를 알 수 있다.
    XCom에는 큰 원문 대신 ``pageNo``와 ``totalCount``만 전달하고, 반환한 계획
    하나당 Airflow mapped Task 하나가 생성된다.
    """
    query_window = collection_plan.get("queryWindow")
    if not isinstance(query_window, dict):
        raise ParticipationRegionPayloadError(
            "Participation-region collection plan does not contain queryWindow object"
        )

    num_of_rows = _required_int(collection_plan, "numOfRows", minimum=1)
    collection_page_no = _required_int(collection_plan, "pageNo", minimum=1)
    first_page_no = _required_int(first_page_result, "pageNo", minimum=1)
    total_count = _required_int(first_page_result, "totalCount", minimum=0)
    if first_page_no != collection_page_no:
        raise ParticipationRegionPayloadError(
            "Participation-region first page result does not match collection plan pageNo"
        )

    _required_int(collection_plan, "collectionRunId", minimum=1)
    collection_operation = collection_plan.get("collectionOperation")
    if not isinstance(collection_operation, str) or not collection_operation:
        raise ParticipationRegionPayloadError(
            "Participation-region collection plan does not contain collectionOperation"
        )

    page_count = ceil(total_count / num_of_rows) if total_count > 0 else 0
    return [
        {
            "queryWindow": query_window,
            "inqryDiv": collection_plan["inqryDiv"],
            "pageNo": page_no,
            "numOfRows": num_of_rows,
            "collectionRunId": collection_plan["collectionRunId"],
            "collectionOperation": collection_plan["collectionOperation"],
        }
        for page_no in range(first_page_no + 1, page_count + 1)
    ]


def collect_participation_region_window_source_payload(
    nara_base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
    collection_run_id: int,
    collection_operation: str,
    inqry_div: InqryDiv | str = InqryDiv.REGISTERED_AT,
) -> dict[str, object]:
    """나라장터 한 페이지를 조회해 Backend 원본 접수용 envelope를 만든다.

    동일한 조회 조건은 항상 같은 ``requestKey``를 만들기 때문에 Airflow가
    Task를 재시도해도 Backend가 같은 원본 요청을 중복 저장하지 않을 수 있다.
    참가가능지역 해석과 공고-지역 관계 저장은 이 함수가 아니라 Backend 책임이다.
    """
    normalized_inqry_div = InqryDiv(inqry_div)
    payload_json = fetch_participation_region_window_page(
        base_url=nara_base_url,
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=normalized_inqry_div,
        timeout_seconds=timeout_seconds,
    )

    request_key = build_request_key(
        operation=PARTICIPATION_REGION_OPERATION,
        inqry_div=normalized_inqry_div.value,
        inqry_bgn_dt=query_window["inqryBgnDt"],
        inqry_end_dt=query_window["inqryEndDt"],
        page_no=page_no,
        num_of_rows=num_of_rows,
    )
    request_params = build_participation_region_window_request_metadata(
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=normalized_inqry_div,
    )

    # payloadJson은 원문 그대로 보존한다. DAG가 이 값을 같은 Task 안에서 곧바로
    # Backend에 전송하므로 큰 원문이 Airflow metadata DB(XCom)에 남지 않는다.
    return {
        "source": SOURCE,
        "operation": PARTICIPATION_REGION_OPERATION,
        "requestKey": request_key,
        "requestParams": request_params,
        "payloadJson": payload_json,
        "fetchedAt": pendulum.now(KST).to_iso8601_string(),
        "requestScope": WINDOW_REQUEST_SCOPE,
        "collectionRunId": collection_run_id,
        "collectionOperation": collection_operation,
    }
