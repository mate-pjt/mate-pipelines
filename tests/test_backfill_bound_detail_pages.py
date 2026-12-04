import copy
import unittest
from unittest.mock import Mock, patch

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_detail_pages import sync_bound_restriction_page
from mate_pipelines.backfill.page_runtime import BackfillRuntime

from tests import test_backfill_bound_details as fixtures


class BoundRestrictionPageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundDetailClientTests()
        fixture.setUp()
        self.context = fixture.context
        self.runtime = BackfillRuntime("https://backend.invalid", {"LICENSE_LIMIT": "https://license.invalid",
            "PARTICIPATION_REGION": "https://region.invalid"}, "fixture-key", "fixture-token")
        self.plan = {"requestScope": "WINDOW", "queryWindow": self.context.window.source_window(),
            "inqryDiv": "3", "pageNo": 2, "numOfRows": 10}
        self.raw = {"requestKey": "original-page-key", "payloadJson": {
            "response": {"header": {"resultCode": "00"}, "body": {"totalCount": 12, "items": [{"value": "kept"}]}}}}

    def run_page(self, operation, plan=None, guard=None):
        return sync_bound_restriction_page(context=self.context, runtime=self.runtime, operation=operation,
            collection_plan=plan or self.plan, assert_claim_active=guard or Mock())

    def test_window_uses_explicit_query_and_reuses_collector_owner_and_raw(self):
        for operation, collector in (("LICENSE_LIMIT", "collect_license_limit_window_source_payload"),
                                     ("PARTICIPATION_REGION", "collect_participation_region_window_source_payload")):
            before = copy.deepcopy(self.raw)
            with (
                self.subTest(operation=operation),
                patch("mate_pipelines.backfill.bound_detail_pages." + collector, return_value=self.raw) as collect,
                patch(
                    "mate_pipelines.backfill.bound_target_pages.post_source_payload_to_backend",
                    return_value={"status": "RECEIVED"},
                ) as post,
            ):
                self.assertEqual(self.run_page(operation), {"pageNo": 2, "totalCount": 12})
                self.assertEqual(collect.call_args.kwargs["inqry_div"], "3")
                self.assertEqual(collect.call_args.kwargs["collection_run_id"], 42)
                body = post.call_args.kwargs["request_payload"]
                self.assertIs(body["payloadJson"], self.raw["payloadJson"])
                self.assertEqual(
                    body["rangeOwnership"], {"attemptId": "3", "claimKey": self.context.claim_key(), "generation": "1"}
                )
                self.assertNotEqual(body["requestKey"], self.raw["requestKey"])
                if operation == "LICENSE_LIMIT":
                    self.assertTrue(post.call_args.kwargs["endpoint_url"].endswith("/source-payloads/ingest"))
            self.assertEqual(self.raw, before)

    def test_direct_license_and_retry_key_are_stable(self):
        plan = {"requestScope": "BID_NOTICE", "bidNtceNo": "notice", "bidNtceOrd": "00", "pageNo": 1, "numOfRows": 10}
        with (
            patch(
                "mate_pipelines.backfill.bound_detail_pages.collect_license_limit_source_payload", return_value=self.raw
            ),
            patch("mate_pipelines.backfill.bound_target_pages.post_source_payload_to_backend", return_value={}) as post,
        ):
            self.run_page("LICENSE_LIMIT", plan)
            self.run_page("LICENSE_LIMIT", plan)
        self.assertEqual(post.call_args_list[0].kwargs["request_payload"]["requestKey"],
                         post.call_args_list[1].kwargs["request_payload"]["requestKey"])

    def test_unknown_scope_and_region_direct_do_not_call_source(self):
        for plan in ({**self.plan, "requestScope": "UNKNOWN"}, {**self.plan, "inqryDiv": "2"},
                     {"requestScope": "BID_NOTICE", "pageNo": 1, "numOfRows": 10}):
            with patch(
                "mate_pipelines.backfill.bound_detail_pages.collect_participation_region_window_source_payload"
            ) as collect:
                with self.assertRaises(BackendCollectionRunError):
                    self.run_page("PARTICIPATION_REGION", plan)
                collect.assert_not_called()

    def test_bound_window_query_types_have_distinct_keys_without_changing_legacy_key(self):
        with (
            patch(
                "mate_pipelines.backfill.bound_detail_pages.collect_license_limit_window_source_payload",
                return_value=self.raw,
            ),
            patch("mate_pipelines.backfill.bound_target_pages.post_source_payload_to_backend", return_value={}) as post,
        ):
            for query in ("1", "3", "1"):
                self.run_page("LICENSE_LIMIT", {**self.plan, "inqryDiv": query})
        keys = [call.kwargs["request_payload"]["requestKey"] for call in post.call_args_list]
        self.assertEqual(keys[0], keys[2])
        self.assertNotEqual(keys[0], keys[1])
        self.assertEqual(self.raw["requestKey"], "original-page-key")

    def test_expired_owner_stops_before_source(self):
        with patch("mate_pipelines.backfill.bound_detail_pages.collect_license_limit_window_source_payload") as collect:
            with self.assertRaises(RuntimeError):
                self.run_page("LICENSE_LIMIT", guard=Mock(side_effect=RuntimeError("stopped")))
            collect.assert_not_called()
