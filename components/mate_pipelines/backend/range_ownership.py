"""기존 typed client에 전달하는 범위 owner 세 필드의 wire 형식만 검산한다."""

import re
from uuid import UUID


def range_owner_body(owner):
    """실행권을 발급하지 않고 명시된 owner를 복사하며 구 unbound 호출의 생략을 보존한다."""
    if owner is None:
        return {}
    try:
        if type(owner) is not dict or set(owner) != {"attemptId", "claimKey", "generation"}:
            raise ValueError()
        for name in ("attemptId", "generation"):
            value = owner[name]
            if type(value) is not str or re.fullmatch(r"[1-9][0-9]{0,18}", value) is None or int(value) > 2**63 - 1:
                raise ValueError()
        if type(owner["claimKey"]) is not str or str(UUID(owner["claimKey"])) != owner["claimKey"]:
            raise ValueError()
    except (ValueError, TypeError, AttributeError):
        raise ValueError("Range ownership contract mismatch") from None
    return {"rangeOwnership": dict(owner)}
