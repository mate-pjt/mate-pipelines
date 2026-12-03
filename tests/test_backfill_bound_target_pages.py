import copy
import unittest
from unittest.mock import Mock, patch

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_target_pages import post_bound_source_payload, sync_bound_target_page
from mate_pipelines.backfill.page_runtime import BackfillRuntime

from tests import test_backfill_bound_details as fixtures


class BoundTargetPageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundDetailClientTests()
        fixture.setUp()
        self.context = fixture.context
        self.runtime = BackfillRuntime("https://backend.invalid", {}, "fixture-key")

    def test_existing_typed_envelopes_and_receipt_clients_are_preserved(self):
        for operation, client in (("BASE_AMOUNT", "post_source_payload_to_backend"),
                                  ("PURCHASE_ITEM", "post_purchase_item_source_payload"),
                                  ("BID_RESULT", "ingest_bid_result_source_payload")):
            raw_key = "payload" if operation == "BASE_AMOUNT" else "payloadJson"
            payload = {"requestKey": "server-direct-key:page=2", "collectionRunId": 42,
                "collectionOperation": operation, raw_key: {"kept": "raw"}, "targetId": 123,
                "targetPageCount": 2, "nextCheckAt": "server-selected-value"}
            before = copy.deepcopy(payload)
            events = []
            with self.subTest(operation=operation), patch("mate_pipelines.backfill.bound_target_pages." + client,
                    side_effect=lambda events=events, **_: events.append("ingested") or {}) as post:
                result = sync_bound_target_page(
                    context=self.context,
                    runtime=self.runtime,
                    operation=operation,
                    page_no=2,
                    collect_source_payload=lambda payload=payload: payload,
                    get_total_count=lambda raw, events=events: events.append("count") or 12,
                    assert_claim_active=lambda events=events: events.append("check"),
                )
                body = post.call_args.kwargs["request_payload"]
                self.assertEqual({k:v for k,v in body.items() if k != "rangeOwnership"}, before)
                self.assertEqual(body["rangeOwnership"]["attemptId"], "3")
                self.assertNotIn("runId", body["rangeOwnership"])
                self.assertEqual(result, {"pageNo": 2, "totalCount": 12})
                self.assertEqual(events, ["check", "check", "ingested", "count"])
            self.assertEqual(payload, before)

    def test_conflicting_run_operation_owner_fail_before_ingest(self):
        baseline = {"requestKey": "key", "payload": {}}
        for changed in ({"collectionRunId": True}, {"collectionRunId": 9}, {"collectionOperation": "BID_RESULT"},
                        {"rangeOwnership": {"attemptId": "other"}}):
            with patch("mate_pipelines.backfill.bound_target_pages.post_source_payload_to_backend") as post:
                with self.assertRaises(BackendCollectionRunError):
                    post_bound_source_payload(context=self.context, runtime=self.runtime, operation="BASE_AMOUNT",
                        payload={**baseline, **changed}, assert_claim_active=Mock())
                post.assert_not_called()

    def test_delivery_error_never_returns_normal_empty_or_recollects(self):
        collect = Mock(return_value={"requestKey": "key", "payloadJson": {}})
        count = Mock(return_value=0)
        with patch(
            "mate_pipelines.backfill.bound_target_pages.ingest_bid_result_source_payload",
            side_effect=RuntimeError("unconfirmed"),
        ):
            with self.assertRaises(RuntimeError):
                sync_bound_target_page(context=self.context, runtime=self.runtime, operation="BID_RESULT", page_no=1,
                    collect_source_payload=collect, get_total_count=count, assert_claim_active=Mock())
        collect.assert_called_once()
        count.assert_not_called()
