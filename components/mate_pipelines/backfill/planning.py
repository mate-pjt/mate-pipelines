"""시계·환경·외부 호출 없이 백필 범위와 재시도 식별자를 계획한다."""

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256

from mate_pipelines.nara.bid_notice_sources import BID_NOTICE_SOURCE_CONFIGS

KST = timezone(timedelta(hours=9))
QUERY_TYPES = ("REGISTERED_AT", "CHANGED_AT")


@dataclass(frozen=True, slots=True)
class BackfillGroup:
    """하나의 원본 목록 API와 조회 기준을 고정한다."""

    source_operation: str
    query_type: str


SUPPORTED_GROUPS = tuple(
    BackfillGroup(source.source_operation, query_type)
    for source in BID_NOTICE_SOURCE_CONFIGS
    for query_type in QUERY_TYPES
)


def _integer(value: int, name: str, minimum: int = 1) -> None:
    """불리언·문자열·음수를 제한 설정이나 페이지 수로 받아들이지 않는다."""
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}")


@dataclass(frozen=True, slots=True)
class PlanningLimits:
    """런타임이 승인한 범위·동시 계획·페이지 상한을 순수 계획기에 주입한다."""

    max_windows: int
    batch_size: int
    max_page_size: int
    max_pages_per_group: int

    def __post_init__(self) -> None:
        """잘못된 상한은 계획을 만들기 전에 거절한다."""
        for name in ("max_windows", "batch_size", "max_page_size", "max_pages_per_group"):
            _integer(getattr(self, name), name)
        if self.batch_size > self.max_windows:
            raise ValueError("batch_size exceeds max_windows")


def _key(kind: str, *parts: object) -> str:
    """구분자가 포함된 ID도 충돌 없이 같은 논리 입력의 짧은 키로 만든다."""
    encoded = json.dumps(parts, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return f"backfill:v1:{kind}:{sha256(encoded).hexdigest()}"


def _identifier(value: str | int, name: str) -> str:
    """Backend가 발급한 식별자를 검증하며 새 시도 세대를 생성하지 않는다."""
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return str(value)
    if isinstance(value, str) and value and value == value.strip():
        return value
    raise ValueError(f"{name} must be a nonempty identifier")


def _instant(value: datetime, name: str) -> datetime:
    """시간대와 분 경계를 명시한 instant만 KST로 정규화한다."""
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    if value.second or value.microsecond:
        raise ValueError(f"{name} must be minute-aligned")
    try:
        normalized = value.astimezone(KST)
    except (OverflowError, ValueError) as error:
        raise ValueError(f"{name} is outside the supported datetime range") from error
    if normalized.second or normalized.microsecond:
        raise ValueError(f"{name} must be minute-aligned in KST")
    return normalized


def _calendar_date(value: str) -> date:
    """관리자 날짜는 정확한 YYYY-MM-DD만 허용해 시간 입력의 묵시적 절삭을 막는다."""
    if not isinstance(value, str) or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
        raise ValueError("date must use YYYY-MM-DD")
    return date.fromisoformat(value)


@dataclass(frozen=True, slots=True)
class BackfillWindow:
    """부분일을 포함하는 실제 조회 범위와 해당 시도의 Run 키를 보존한다."""

    start: datetime
    end_exclusive: datetime
    run_key: str

    def source_window(self) -> dict[str, str]:
        """포함 종료를 쓰는 기존 Run과 분 단위 원본 API에만 경계를 변환한다."""
        last_minute = self.end_exclusive - timedelta(minutes=1)
        return {
            "collectionMode": "BACKFILL",
            "windowStart": self.start.isoformat(),
            "windowEnd": (self.end_exclusive - timedelta(seconds=1)).isoformat(),
            "inqryBgnDt": f"{self.start.year:04d}{self.start:%m%d%H%M}",
            "inqryEndDt": f"{last_minute.year:04d}{last_minute:%m%d%H%M}",
        }


@dataclass(frozen=True, slots=True)
class BackfillPlan:
    """원문 없이 전체 window와 고정된 그룹·페이지 설정만 담는 불변 계획이다."""

    request_key: str
    attempt_key: str
    windows: tuple[BackfillWindow, ...]
    groups: tuple[BackfillGroup, ...]
    page_size: int
    limits: PlanningLimits

    def window_batches(self) -> tuple[tuple[BackfillWindow, ...], ...]:
        """전체 기간을 보존하되 한 번에 활성화할 window 묶음 크기를 제한한다."""
        size = self.limits.batch_size
        return tuple(self.windows[index:index + size] for index in range(0, len(self.windows), size))

    def group_key(self, window: BackfillWindow, group: BackfillGroup) -> str:
        """현재 승인 계획에 속한 window·그룹만 재시도용 수집 키로 연결한다."""
        if window not in self.windows or group not in self.groups:
            raise ValueError("window or group is not in this plan")
        return _key("group", window.run_key, group.source_operation, group.query_type, self.page_size)

    def page_key(self, window: BackfillWindow, group: BackfillGroup, page_no: int) -> str:
        """페이지 재시도는 같은 키를 쓰고 승인된 최대 페이지 수를 넘지 못하게 한다."""
        _integer(page_no, "page_no")
        if page_no > self.limits.max_pages_per_group:
            raise ValueError("page_no exceeds max_pages_per_group")
        return _key("page", self.group_key(window, group), page_no)

    def page_numbers(self, total_count: int) -> range:
        """첫 응답 건수로 전체 페이지를 정하되 0건도 첫 응답 증거를 요구한다.

        뒤 응답의 총건수 변동과 실제 저장 완료는 Backend가 검증한다.
        """
        _integer(total_count, "total_count", minimum=0)
        count = max(1, (total_count + self.page_size - 1) // self.page_size)
        if count > self.limits.max_pages_per_group:
            raise ValueError("total_count exceeds max_pages_per_group")
        return range(1, count + 1)


def plan_range(
    start: datetime,
    end_exclusive: datetime,
    *,
    request_id: str | int,
    attempt_id: str | int,
    page_size: int,
    limits: PlanningLimits,
    eligible_end_exclusive: datetime,
    groups: Sequence[BackfillGroup] = SUPPORTED_GROUPS,
) -> BackfillPlan:
    """승인된 전체 범위를 일 경계로 나누며 일부를 자르거나 새 시도를 만들지 않는다.

    미래·유예시간을 제외한 마지막 허용 경계와 실행 상한은 호출자가 주입한다.
    전체 window 수를 먼저 확인하므로 초과 입력은 부분 계획 없이 실패한다.
    """
    start = _instant(start, "start")
    end_exclusive = _instant(end_exclusive, "end_exclusive")
    cutoff = _instant(eligible_end_exclusive, "eligible_end_exclusive")
    if start >= end_exclusive:
        raise ValueError("range must be nonempty and ordered")
    if end_exclusive > cutoff:
        raise ValueError("range exceeds eligible_end_exclusive")
    if not isinstance(limits, PlanningLimits):
        raise ValueError("limits must be PlanningLimits")
    _integer(page_size, "page_size")
    if page_size > limits.max_page_size:
        raise ValueError("page_size exceeds max_page_size")
    if not isinstance(groups, (list, tuple)) or not groups or len(groups) > len(SUPPORTED_GROUPS):
        raise ValueError("groups must be a nonempty supported subset")
    if any(not isinstance(group, BackfillGroup) or group not in SUPPORTED_GROUPS for group in groups):
        raise ValueError("unsupported group")
    if len(set(groups)) != len(groups):
        raise ValueError("duplicate group")
    selected = tuple(group for group in SUPPORTED_GROUPS if group in groups)
    last_date = (end_exclusive - timedelta(minutes=1)).date()
    window_count = (last_date - start.date()).days + 1
    if window_count > limits.max_windows:
        raise ValueError("range exceeds max_windows")
    request_key = _key(
        "request", _identifier(request_id, "request_id"), start.isoformat(), end_exclusive.isoformat(),
        [(group.source_operation, group.query_type) for group in selected], page_size,
    )
    attempt_key = _key("attempt", request_key, _identifier(attempt_id, "attempt_id"))
    windows = []
    current = start
    for index in range(window_count):
        # 마지막 날은 다음 날짜를 계산하지 않아 datetime 최댓값에서도 넘치지 않는다.
        boundary = end_exclusive if index == window_count - 1 else datetime.combine(
            current.date() + timedelta(days=1), time.min, tzinfo=KST,
        )
        windows.append(BackfillWindow(
            current, boundary, _key("run", attempt_key, current.isoformat(), boundary.isoformat()),
        ))
        current = boundary
    return BackfillPlan(request_key, attempt_key, tuple(windows), selected, page_size, limits)


def plan_date_range(start_date: str, end_date: str, **options) -> BackfillPlan:
    """KST 포함 날짜 범위를 다음 날 자정의 제외 종료로 바꿔 전체 계획을 만든다."""
    start = _calendar_date(start_date)
    end = _calendar_date(end_date)
    try:
        end_exclusive = datetime.combine(end + timedelta(days=1), time.min, tzinfo=KST)
    except OverflowError as error:
        raise ValueError("end_date exceeds the supported datetime range") from error
    return plan_range(datetime.combine(start, time.min, tzinfo=KST), end_exclusive, **options)
