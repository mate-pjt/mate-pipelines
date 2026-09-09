import pendulum

from enum import StrEnum


KST = "Asia/Seoul"


class CollectionMode(StrEnum):
    BACKFILL = "BACKFILL"
    INCREMENTAL = "INCREMENTAL"


def _format_nara_datetime(value) -> str:
    return value.format("YYYYMMDDHHmm")


def _build_query_window(
    collection_mode: CollectionMode,
    window_start,
    window_end,
) -> dict[str, str]:
    return {
        "collectionMode": collection_mode.value,
        "inqryBgnDt": _format_nara_datetime(window_start),
        "inqryEndDt": _format_nara_datetime(window_end),
        "windowStart": window_start.to_iso8601_string(),
        "windowEnd": window_end.to_iso8601_string(),
    }


def build_daily_windows(start_date: str, end_date: str) -> list[dict[str, str]]:
    current_date = pendulum.parse(start_date, tz=KST).date()
    last_date = pendulum.parse(end_date, tz=KST).date()

    windows = []

    while current_date <= last_date:
        window_start = pendulum.datetime(
            current_date.year,
            current_date.month,
            current_date.day,
            0,
            0,
            0,
            tz=KST,
        )
        window_end = pendulum.datetime(
            current_date.year,
            current_date.month,
            current_date.day,
            23,
            59,
            59,
            tz=KST,
        )

        windows.append(_build_query_window(CollectionMode.BACKFILL, window_start, window_end))
        current_date = current_date.add(days=1)

    return windows


def build_incremental_window(
    logical_date,
    window_minutes: int = 30,
    overlap_minutes: int = 0,
) -> dict[str, str]:
    logical_kst = logical_date.in_timezone(KST)

    window_end = logical_kst.subtract(seconds=1)
    window_start = logical_kst.subtract(minutes=window_minutes + overlap_minutes)

    return _build_query_window(CollectionMode.INCREMENTAL, window_start, window_end)

