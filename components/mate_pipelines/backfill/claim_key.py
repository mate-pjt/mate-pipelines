"""재시도 횟수와 무관하게 같은 논리 Airflow 실행의 claim UUID를 복원한다."""

import json
from uuid import UUID, uuid5


# uuid5(NAMESPACE_URL, "urn:mate:backfill:claim-key:v1")의 고정 결과다.
# namespace 또는 아래 V1 인코딩을 바꾸면 기존 claim을 복원할 수 없다.
CLAIM_NAMESPACE_V1 = UUID("773fc5e1-6615-5fb7-bc5d-c2778f5386dc")


def build_claim_key(*, dag_run_id: str, logical_task_id: str, map_index: int) -> str:
    """고정 run·논리 task·map index로 동일 재시도의 claim UUIDv5를 만든다.

    -1은 unmapped 문맥이며 mapped index와 서버 target의 고정 연결은 호출자 책임이다.
    문자열은 공백 여부만 검사하고 trim·정규화하지 않는다. V1 JSON 배열의 순서와
    escaping을 고정해 구분자가 있는 ID도 구별하며 try_number·시각·환경은 읽지 않는다.
    이 식별자는 Backend 실행권이나 새로운 복구 attempt를 자체 발급하지 않는다.
    """
    for value in (dag_run_id, logical_task_id):
        if type(value) is not str or not 1 <= len(value) <= 250 or not value.strip():
            raise ValueError("claim identifiers must be nonblank strings of length 1..250")
    if type(map_index) is not int or not -1 <= map_index <= 2**31 - 1:
        raise ValueError("claim map_index must be an integer in -1..2147483647")
    canonical = json.dumps(
        ["mate-backfill-claim", 1, dag_run_id, logical_task_id, map_index],
        ensure_ascii=True, separators=(",", ":"),
    )
    return str(uuid5(CLAIM_NAMESPACE_V1, canonical))
