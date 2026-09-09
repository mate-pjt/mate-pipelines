from mate_pipelines.nara.license_limit_payloads import (
    LicenseLimitPayloadError,
    build_remaining_license_limit_window_page_plans,
    collect_license_limit_window_source_payload,
    get_license_limit_total_count,
)


def build_remaining_license_limit_page_plans(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    return build_remaining_license_limit_window_page_plans(
        collection_plan,
        first_page_result,
    )


def get_license_limit_page_total_count(payload_json: dict[str, object]) -> int:
    return get_license_limit_total_count(payload_json)


__all__ = [
    "LicenseLimitPayloadError",
    "build_remaining_license_limit_page_plans",
    "collect_license_limit_window_source_payload",
    "get_license_limit_page_total_count",
]
