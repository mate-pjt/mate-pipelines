import unittest
from unittest.mock import Mock, patch

from mate_pipelines.nara.client import (
    fetch_purchase_item_bid_notice_page,
    fetch_purchase_item_window_page,
)
from mate_pipelines.nara.purchase_item_payloads import (
    GOODS_PURCHASE_ITEM_OPERATION,
    SERVICE_PURCHASE_ITEM_OPERATION,
    PurchaseItemPayloadError,
    build_purchase_item_direct_source_payload,
    build_remaining_purchase_item_window_page_plans,
    collect_purchase_item_window_source_payload,
    get_purchase_item_source_config,
    get_purchase_item_total_count,
)


TOKEN = "11111111-2222-3333-4444-555555555555"
RAW = {"response": {"body": {"totalCount": 1, "items": {"item": [{}]}}}}


class PurchaseItemPayloadTests(unittest.TestCase):
    @patch("mate_pipelines.nara.client._fetch_nara_json")
    def test_nara_client_uses_registered_window_and_bid_notice_query_contracts(self, fetch):
        fetch.return_value = RAW
        fetch_purchase_item_window_page(
            "https://nara.test/window",
            "secret",
            {"inqryBgnDt": "202608070000", "inqryEndDt": "202608070029"},
            2,
            999,
            8,
        )
        window_params = fetch.call_args.args[1]
        self.assertEqual(window_params["inqryDiv"], "1")
        self.assertEqual(window_params["pageNo"], 2)
        self.assertEqual(window_params["inqryBgnDt"], "202608070000")

        fetch_purchase_item_bid_notice_page(
            "https://nara.test/direct",
            "secret",
            "20260807001",
            3,
            999,
            8,
        )
        direct_params = fetch.call_args.args[1]
        self.assertEqual(direct_params["inqryDiv"], "2")
        self.assertEqual(direct_params["bidNtceNo"], "20260807001")
        self.assertEqual(direct_params["pageNo"], 3)
        self.assertNotIn("bidNtceOrd", direct_params)

    def test_goods_and_service_have_distinct_source_contracts(self):
        goods = get_purchase_item_source_config("goods")
        service = get_purchase_item_source_config("SERVICE")
        self.assertEqual(goods.source_operation, GOODS_PURCHASE_ITEM_OPERATION)
        self.assertEqual(service.source_operation, SERVICE_PURCHASE_ITEM_OPERATION)
        self.assertNotEqual(goods.source_operation, service.source_operation)
        self.assertNotEqual(goods.task_group_id, service.task_group_id)
        with self.assertRaises(PurchaseItemPayloadError):
            get_purchase_item_source_config("CONSTRUCTION")

    @patch("mate_pipelines.nara.purchase_item_payloads.fetch_purchase_item_window_page")
    def test_window_envelope_keeps_raw_payload_and_deterministic_non_secret_key(self, fetch):
        fetch.return_value = RAW
        query_window = {
            "inqryBgnDt": "202608070000",
            "inqryEndDt": "202608070029",
        }
        common = dict(
            nara_base_url="https://nara.test",
            service_key="secret-key",
            query_window=query_window,
            collection_mode="INCREMENTAL",
            page_no=1,
            num_of_rows=999,
            timeout_seconds=8,
            collection_run_id=101,
        )
        goods = collect_purchase_item_window_source_payload(
            config=get_purchase_item_source_config("GOODS"), **common
        )
        repeated = collect_purchase_item_window_source_payload(
            config=get_purchase_item_source_config("GOODS"), **common
        )
        service = collect_purchase_item_window_source_payload(
            config=get_purchase_item_source_config("SERVICE"), **common
        )
        self.assertEqual(goods["requestKey"], repeated["requestKey"])
        self.assertNotEqual(goods["requestKey"], service["requestKey"])
        self.assertIs(goods["payloadJson"], RAW)
        self.assertNotIn("secret-key", goods["requestKey"])
        self.assertNotIn("serviceKey", goods["requestParams"])
        self.assertNotIn("collectionTargetId", goods)

    def test_total_count_and_window_pagination_cover_zero_and_boundaries(self):
        self.assertEqual(get_purchase_item_total_count(RAW), 1)
        no_data = {"response": {"header": {"resultCode": "03"}}}
        self.assertEqual(get_purchase_item_total_count(no_data), 0)
        for value in (True, -1, "1", None):
            with self.subTest(value=value), self.assertRaises(PurchaseItemPayloadError):
                get_purchase_item_total_count(
                    {"response": {"body": {"totalCount": value}}}
                )

        plan = {
            "queryWindow": {"collectionMode": "INCREMENTAL"},
            "businessType": "GOODS",
            "pageNo": 1,
            "numOfRows": 2,
            "collectionRunId": 101,
        }
        self.assertEqual(
            [item["pageNo"] for item in build_remaining_purchase_item_window_page_plans(
                plan, {"pageNo": 1, "totalCount": 5}
            )],
            [2, 3],
        )
        self.assertEqual(
            build_remaining_purchase_item_window_page_plans(
                plan, {"pageNo": 1, "totalCount": 0}
            ),
            [],
        )
        with self.assertRaises(PurchaseItemPayloadError):
            build_remaining_purchase_item_window_page_plans(
                plan, {"pageNo": 2, "totalCount": 5}
            )

    def test_direct_pages_derive_keys_and_preserve_manual_fencing(self):
        target = {
            "targetId": 9,
            "bidNtceNo": "20260807001",
            "businessType": "SERVICE",
            "directRequestKey": "backend-seed",
        }
        payload = build_purchase_item_direct_source_payload(
            target=target,
            payload_json=RAW,
            collection_mode="MANUAL_REPAIR",
            collection_run_id=101,
            page_no=2,
            target_page_count=3,
            num_of_rows=999,
            manual_collection_request_id=7,
            manual_processing_token=TOKEN,
        )
        self.assertEqual(payload["requestKey"], "backend-seed:page=2")
        self.assertEqual(payload["targetPageCount"], 3)
        self.assertEqual(payload["manualCollectionRequestId"], 7)
        self.assertEqual(payload["manualProcessingToken"], TOKEN)
        self.assertIs(payload["payloadJson"], RAW)
        self.assertNotIn("bidNtceOrd", payload["requestParams"])


if __name__ == "__main__":
    unittest.main()
