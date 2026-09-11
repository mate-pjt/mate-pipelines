"""서버가 제공한 갱신 순번으로 동일 lease 갱신 요청의 UUID를 복원한다."""

import json
from uuid import UUID, uuid5


# uuid5(NAMESPACE_URL, "urn:mate:backfill:renewal-key:v1")의 고정 결과다.
# claim과 용도를 분리하며 namespace와 V1 인코딩은 기존 요청 복원을 위해 유지한다.
RENEWAL_NAMESPACE_V1 = UUID("47ea78fd-b043-5b51-9bf8-250e1c3f1eff")


def build_renewal_key(*, attempt_id: int, generation: int, renewal_sequence: int) -> str:
    """서버의 attempt·generation·다음 갱신 순번으로 멱등 UUIDv5를 만든다.

    세 값은 양의 Long 범위여야 하며 최초 미갱신 상태의 sequence 0은 받지 않는다.
    순번을 증가·추정하거나 환경·시계를 읽지 않는다. V1 JSON 배열의 순서와
    인코딩을 고정하며 실제 갱신 허가와 현재 lease 검증은 Backend 책임이다.
    """
    for value in (attempt_id, generation, renewal_sequence):
        if type(value) is not int or not 1 <= value <= 2**63 - 1:
            raise ValueError("renewal identifiers must be integers in 1..9223372036854775807")
    canonical = json.dumps(
        ["mate-backfill-renewal", 1, attempt_id, generation, renewal_sequence],
        ensure_ascii=True, separators=(",", ":"),
    )
    return str(uuid5(RENEWAL_NAMESPACE_V1, canonical))
