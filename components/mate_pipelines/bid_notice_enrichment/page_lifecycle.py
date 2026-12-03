from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

PagePlan = dict[str, object]
SourcePayload = dict[str, object]


class PagePayloadError(RuntimeError):
    """A collected page cannot satisfy the shared pagination contract."""


class ExpandableTaskFactory(Protocol):
    def expand(self, **mapped_kwargs: object) -> Any: ...


@dataclass(frozen=True)
class PaginatedPageNodes:
    first_result: Any
    remaining_plans: Any
    remaining_syncs: Any
    delivered: Any


def sync_paginated_page(
    collection_plan: PagePlan,
    *,
    collect_source_payload: Callable[[PagePlan], SourcePayload],
    deliver_source_payload: Callable[[SourcePayload], object],
    get_total_count: Callable[[dict[str, object]], int],
) -> dict[str, int]:
    """Collect, preserve, and validate one page without operation-specific policy."""

    source_payload = collect_source_payload(collection_plan)
    payload_json = source_payload.get("payloadJson")
    if not isinstance(payload_json, dict):
        raise PagePayloadError(
            "Collected source payload does not contain payloadJson object"
        )

    deliver_source_payload(source_payload)
    total_count = get_total_count(payload_json)
    return {
        "pageNo": int(collection_plan["pageNo"]),
        "totalCount": total_count,
    }


def wire_paginated_pages(
    *,
    first_plan: Any,
    sync_first_page: Callable[[Any], Any],
    build_remaining_plans: Callable[[Any, Any], Any],
    sync_remaining_page: ExpandableTaskFactory,
    delivered: Callable[[], Any],
) -> PaginatedPageNodes:
    """Create the fixed first/remaining/mapped/delivered topology at parse time."""

    first_result = sync_first_page(first_plan)
    remaining_plans = build_remaining_plans(first_plan, first_result)
    remaining_syncs = sync_remaining_page.expand(collection_plan=remaining_plans)
    delivered_node = delivered()
    first_result >> delivered_node
    remaining_syncs >> delivered_node
    return PaginatedPageNodes(
        first_result=first_result,
        remaining_plans=remaining_plans,
        remaining_syncs=remaining_syncs,
        delivered=delivered_node,
    )
