import unittest
from dataclasses import replace
from unittest.mock import Mock, patch

from mate_pipelines.backfill.bound_purchase_pages import BoundPurchaseSourceFailure, collect_bound_purchase_pages
from mate_pipelines.backfill.page_runtime import BackfillRuntime
from mate_pipelines.nara.client import NaraApiError

from tests import test_backfill_bound_initial_base_page as fixtures

MODULE = "mate_pipelines.backfill.bound_purchase_pages."


class BoundPurchasePageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundInitialBasePageTests()
        fixture.setUp()
        self.context = replace(fixture.context, plan=replace(fixture.context.plan, page_size=10))
        self.runtime = BackfillRuntime(
            "https://backend.invalid", {"PURCHASE_ITEM:GOODS": "https://goods.invalid"}, "fixture"
        )
        self.target = {"targetId": 9, "bidNoticeId": 1, "bidNtceNo": "TEST", "bidNtceOrd": "00",
            "businessType": "GOODS", "directRequestKey": "purchase-key"}
        self.lease = Mock()

    def execute(self):
        return collect_bound_purchase_pages(context=self.context, runtime=self.runtime, target=self.target,
            lease=self.lease, collect_with_retry=lambda call: call())

    def test_three_pages_preserve_raw_and_existing_keys(self):
        raw = [{"response": {"header": {"resultCode": "00"}, "body": {"totalCount": 21,
            "items": [{}] * count}}} for count in (10, 10, 1)]
        delivered = []
        def sync(**kwargs):
            delivered.append(kwargs["collect_source_payload"]())
        with patch(MODULE + "fetch_purchase_item_direct_payload_json", side_effect=raw), \
                patch(MODULE + "sync_bound_target_page", side_effect=sync):
            self.assertEqual(self.execute(), {"pageCount": 3, "totalCount": 21})
        self.assertEqual(
            [row["requestKey"] for row in delivered],
            ["purchase-key:page=1", "purchase-key:page=2", "purchase-key:page=3"],
        )
        self.assertTrue(all(row["targetPageCount"] == 3 and row["collectionMode"] == "BACKFILL" for row in delivered))
        self.assertIs(delivered[2]["payloadJson"], raw[2])

    def test_empty_response_still_delivers_page_one(self):
        raw = {"response": {"header": {"resultCode": "00"}, "body": {"totalCount": 0, "items": []}}}
        with patch(MODULE + "fetch_purchase_item_direct_payload_json", return_value=raw), \
                patch(MODULE + "sync_bound_target_page") as sync:
            self.assertEqual(self.execute(), {"pageCount": 1, "totalCount": 0})
        sync.assert_called_once()

    def test_source_failure_is_distinct_from_delivery(self):
        with patch(
            MODULE + "fetch_purchase_item_direct_payload_json", side_effect=NaraApiError("private", retryable=False)
        ):
            with self.assertRaises(BoundPurchaseSourceFailure):
                self.execute()
        with patch(MODULE + "fetch_purchase_item_direct_payload_json", side_effect=ValueError("local")):
            with self.assertRaises(ValueError):
                self.execute()
