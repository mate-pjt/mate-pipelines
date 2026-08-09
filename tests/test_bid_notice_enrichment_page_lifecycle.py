import unittest
from unittest.mock import Mock

from mate_pipelines.bid_notice_enrichment.page_lifecycle import (
    PagePayloadError,
    sync_paginated_page,
    wire_paginated_pages,
)


class SyncPaginatedPageTests(unittest.TestCase):
    def test_collects_delivers_validates_and_returns_only_pagination_control_data(self):
        events = []
        source_payload = {
            "requestKey": "stable-request-key",
            "payloadJson": {"response": {"body": {"totalCount": 201}}},
        }

        def collect(collection_plan):
            events.append(("collect", collection_plan))
            return source_payload

        def deliver(payload):
            events.append(("deliver", payload))

        def get_total_count(payload_json):
            events.append(("get_total_count", payload_json))
            return 201

        collection_plan = {"pageNo": 2}
        result = sync_paginated_page(
            collection_plan,
            collect_source_payload=collect,
            deliver_source_payload=deliver,
            get_total_count=get_total_count,
        )

        self.assertEqual(result, {"pageNo": 2, "totalCount": 201})
        self.assertEqual(
            events,
            [
                ("collect", collection_plan),
                ("deliver", source_payload),
                ("get_total_count", source_payload["payloadJson"]),
            ],
        )

    def test_rejects_non_object_payload_before_delivery_or_total_count_validation(self):
        deliver = Mock()
        get_total_count = Mock()

        with self.assertRaises(PagePayloadError):
            sync_paginated_page(
                {"pageNo": 1},
                collect_source_payload=lambda _: {"payloadJson": []},
                deliver_source_payload=deliver,
                get_total_count=get_total_count,
            )

        deliver.assert_not_called()
        get_total_count.assert_not_called()

    def test_propagates_backend_failure_without_validating_total_count(self):
        backend_error = RuntimeError("backend unavailable")
        get_total_count = Mock()

        with self.assertRaises(RuntimeError) as raised:
            sync_paginated_page(
                {"pageNo": 1},
                collect_source_payload=lambda _: {"payloadJson": {}},
                deliver_source_payload=Mock(side_effect=backend_error),
                get_total_count=get_total_count,
            )

        self.assertIs(raised.exception, backend_error)
        get_total_count.assert_not_called()

    def test_delivers_source_payload_before_propagating_total_count_failure(self):
        total_count_error = ValueError("invalid totalCount")
        events = []
        source_payload = {"payloadJson": {"response": {}}}

        def deliver(payload):
            events.append(("deliver", payload))

        def get_total_count(payload_json):
            events.append(("get_total_count", payload_json))
            raise total_count_error

        with self.assertRaises(ValueError) as raised:
            sync_paginated_page(
                {"pageNo": 1},
                collect_source_payload=lambda _: source_payload,
                deliver_source_payload=deliver,
                get_total_count=get_total_count,
            )

        self.assertIs(raised.exception, total_count_error)
        self.assertEqual(
            events,
            [
                ("deliver", source_payload),
                ("get_total_count", source_payload["payloadJson"]),
            ],
        )


class WirePaginatedPagesTests(unittest.TestCase):
    def test_creates_fixed_page_nodes_and_connects_both_success_paths_to_join(self):
        edges = []
        calls = []

        class Node:
            def __init__(self, name):
                self.name = name

            def __rshift__(self, other):
                edges.append((self.name, other.name))
                return other

        first_plan = Node("first_plan")
        first_result = Node("first_result")
        remaining_plans = Node("remaining_plans")
        remaining_syncs = Node("remaining_syncs")
        delivered = Node("delivered")

        def sync_first_page(plan):
            calls.append(("sync_first_page", plan))
            return first_result

        def build_remaining_plans(plan, result):
            calls.append(("build_remaining_plans", plan, result))
            return remaining_plans

        class RemainingPageFactory:
            def expand(self, **mapped_kwargs):
                calls.append(("expand", mapped_kwargs))
                return remaining_syncs

        def build_delivered():
            calls.append(("delivered",))
            return delivered

        nodes = wire_paginated_pages(
            first_plan=first_plan,
            sync_first_page=sync_first_page,
            build_remaining_plans=build_remaining_plans,
            sync_remaining_page=RemainingPageFactory(),
            delivered=build_delivered,
        )

        self.assertEqual(
            calls,
            [
                ("sync_first_page", first_plan),
                ("build_remaining_plans", first_plan, first_result),
                ("expand", {"collection_plan": remaining_plans}),
                ("delivered",),
            ],
        )
        self.assertEqual(
            edges,
            [("first_result", "delivered"), ("remaining_syncs", "delivered")],
        )
        self.assertIs(nodes.first_result, first_result)
        self.assertIs(nodes.remaining_plans, remaining_plans)
        self.assertIs(nodes.remaining_syncs, remaining_syncs)
        self.assertIs(nodes.delivered, delivered)


if __name__ == "__main__":
    unittest.main()
