from mate_pipelines.nara.participation_region_payloads import (
    ParticipationRegionPayloadError,
    build_remaining_participation_region_page_plans,
    collect_participation_region_window_source_payload,
    get_participation_region_total_count,
)


def build_remaining_participation_region_plans(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    return build_remaining_participation_region_page_plans(
        collection_plan,
        first_page_result,
    )


def get_participation_region_page_total_count(
    payload_json: dict[str, object],
) -> int:
    return get_participation_region_total_count(payload_json)


__all__ = [
    "ParticipationRegionPayloadError",
    "build_remaining_participation_region_plans",
    "collect_participation_region_window_source_payload",
    "get_participation_region_page_total_count",
]
