import unittest
from unittest.mock import patch

from mate_pipelines.nara.base_amount_payloads import (
    BASE_AMOUNT_SOURCE_CONFIGS,
    BaseAmountPayloadError,
    build_base_amount_bid_notice_request_metadata,
    build_base_amount_window_request_metadata,
    build_remaining_base_amount_window_page_plans,
    collect_automatic_base_amount_source_payload,
    collect_base_amount_window_source_payload,
    collect_manual_base_amount_source_payload,
    get_base_amount_source_config,
    get_base_amount_total_count,
)

WINDOW = {
    "collectionMode": "INCREMENTAL",
    "inqryBgnDt": "202608050000",
    "inqryEndDt": "202608050009",
    "windowStart": "2026-08-05T00:00:00+09:00",
    "windowEnd": "2026-08-05T00:09:59+09:00",
}


def nara_payload(total_count=1):
    return {
        "response": {
            "header": {"resultCode": "00", "resultMsg": "NORMAL SERVICE."},
            "body": {"totalCount": total_count, "items": []},
        }
    }


class BaseAmountPayloadTests(unittest.TestCase):
    @staticmethod
    def plan(**overrides):
        plan = {
            "queryWindow": WINDOW,
            "pageNo": 1,
            "numOfRows": 999,
            "collectionRunId": 101,
            "collectionOperation": "BASE_AMOUNT",
            "businessType": "CONSTRUCTION",
        }
        plan.update(overrides)
        return plan

    def test_request_metadata_is_exact_and_excludes_service_key(self):
        window = build_base_amount_window_request_metadata(WINDOW, 2, 999)
        detail = build_base_amount_bid_notice_request_metadata("20260805001", 1, 999)

        self.assertEqual(
            window,
            {
                "inqryDiv": "1",
                "inqryBgnDt": "202608050000",
                "inqryEndDt": "202608050009",
                "pageNo": 2,
                "numOfRows": 999,
                "type": "json",
            },
        )
        self.assertEqual(
            detail,
            {
                "inqryDiv": "2",
                "bidNtceNo": "20260805001",
                "pageNo": 1,
                "numOfRows": 999,
                "type": "json",
            },
        )
        self.assertNotIn("serviceKey", window)
        self.assertNotIn("serviceKey", detail)

    def test_total_count_handles_no_data_and_rejects_malformed_values(self):
        self.assertEqual(get_base_amount_total_count(nara_payload(0)), 0)
        self.assertEqual(
            get_base_amount_total_count(
                {"response": {"header": {"resultCode": "03"}}}
            ),
            0,
        )
        for value in (None, True, -1, "1", 1.5):
            with self.subTest(value=value):
                with self.assertRaises(BaseAmountPayloadError):
                    get_base_amount_total_count(nara_payload(value))
        for payload in ({}, {"response": []}, {"response": {"body": []}}):
            with self.subTest(payload=payload):
                with self.assertRaises(BaseAmountPayloadError):
                    get_base_amount_total_count(payload)

    def test_pagination_boundaries_and_control_validation(self):
        expected = {0: [], 1: [], 999: [], 1000: [2], 1998: [2], 1999: [2, 3]}
        for total_count, pages in expected.items():
            with self.subTest(total_count=total_count):
                plans = build_remaining_base_amount_window_page_plans(
                    self.plan(), {"pageNo": 1, "totalCount": total_count}
                )
                self.assertEqual([plan["pageNo"] for plan in plans], pages)
                self.assertTrue(all("payload" not in plan for plan in plans))
                self.assertTrue(
                    all(plan["businessType"] == "CONSTRUCTION" for plan in plans)
                )

        invalid = (
            ({}, {"pageNo": 1, "totalCount": 1}),
            (self.plan(pageNo=True), {"pageNo": 1, "totalCount": 1}),
            (self.plan(numOfRows=0), {"pageNo": 1, "totalCount": 1}),
            (self.plan(collectionOperation="A_VALUE"), {"pageNo": 1, "totalCount": 1}),
            (self.plan(), {"pageNo": 2, "totalCount": 1}),
            (self.plan(), {"pageNo": 1, "totalCount": True}),
        )
        for plan, result in invalid:
            with self.subTest(plan=plan, result=result):
                with self.assertRaises(BaseAmountPayloadError):
                    build_remaining_base_amount_window_page_plans(plan, result)

    @patch("mate_pipelines.nara.base_amount_payloads.pendulum.now")
    @patch("mate_pipelines.nara.base_amount_payloads.fetch_base_amount_window_page")
    def test_window_envelope_has_typed_key_and_untouched_classifications(self, fetch, now):
        raw = nara_payload(2)
        raw["response"]["body"]["items"] = [
            {"bidClsfcNo": "1", "bssamt": "100"},
            {"bidClsfcNo": "2", "bssamt": "200"},
        ]
        fetch.return_value = raw
        now.return_value.to_iso8601_string.return_value = "2026-08-05T00:10:00+09:00"

        payloads = {
            business_type: collect_base_amount_window_source_payload(
                "https://nara.test/base",
                "secret",
                WINDOW,
                1,
                999,
                8,
                101,
                business_type,
            )
            for business_type in ("CONSTRUCTION", "GOODS", "SERVICE")
        }
        repeated_goods = collect_base_amount_window_source_payload(
            "https://nara.test/base",
            "secret",
            WINDOW,
            1,
            999,
            8,
            101,
            "GOODS",
        )

        self.assertEqual(
            payloads["GOODS"]["requestKey"], repeated_goods["requestKey"]
        )
        self.assertEqual(
            len({payload["requestKey"] for payload in payloads.values()}), 3
        )
        for business_type, source_payload in payloads.items():
            with self.subTest(business_type=business_type):
                self.assertIs(source_payload["payload"], raw)
                self.assertEqual(source_payload["businessType"], business_type)
                self.assertEqual(source_payload["sourceOperation"], "BASE_AMOUNT")
                self.assertEqual(source_payload["collectionRunId"], 101)
                self.assertEqual(source_payload["requestScope"], "WINDOW")
                self.assertNotIn("serviceKey", source_payload["requestParams"])
        self.assertEqual(
            payloads["GOODS"]["payload"]["response"]["body"]["items"],
            [
                {"bidClsfcNo": "1", "bssamt": "100"},
                {"bidClsfcNo": "2", "bssamt": "200"},
            ],
        )

    def test_source_configs_are_complete_and_business_type_is_strict(self):
        self.assertEqual(
            [config.business_type for config in BASE_AMOUNT_SOURCE_CONFIGS],
            ["CONSTRUCTION", "GOODS", "SERVICE"],
        )
        self.assertEqual(
            [config.nara_operation for config in BASE_AMOUNT_SOURCE_CONFIGS],
            [
                "getBidPblancListInfoCnstwkBsisAmount",
                "getBidPblancListInfoThngBsisAmount",
                "getBidPblancListInfoServcBsisAmount",
            ],
        )
        self.assertEqual(
            [config.url_env_name for config in BASE_AMOUNT_SOURCE_CONFIGS],
            [
                "NARA_CONSTRUCTION_BASE_AMOUNT_URL",
                "NARA_GOODS_BASE_AMOUNT_URL",
                "NARA_SERVICE_BASE_AMOUNT_URL",
            ],
        )
        self.assertEqual(
            get_base_amount_source_config("GOODS").nara_operation,
            "getBidPblancListInfoThngBsisAmount",
        )
        for invalid in (
            None,
            "",
            "goods",
            "UNKNOWN",
            " GOODS",
            "GOODS ",
            True,
            1,
            b"GOODS",
        ):
            with self.subTest(invalid=invalid):
                with self.assertRaises(BaseAmountPayloadError):
                    get_base_amount_source_config(invalid)

    @patch("mate_pipelines.nara.base_amount_payloads.fetch_bid_price_calculation_a_bid_notice")
    @patch("mate_pipelines.nara.base_amount_payloads.fetch_base_amount_bid_notice")
    def test_manual_and_automatic_dispatch_by_target_type(self, fetch_base, fetch_a):
        fetch_base.return_value = nara_payload()
        fetch_a.return_value = nara_payload()
        common = dict(
            base_amount_url="https://nara.test/base",
            bid_price_calculation_a_url="https://nara.test/a",
            service_key="secret",
            bid_ntce_no="20260805001",
            bid_ntce_ord="00",
            business_type="GOODS",
            page_no=1,
            num_of_rows=999,
            timeout_seconds=8,
            request_key="backend-canonical-key",
            collection_run_id=101,
            bid_notice_id=55,
        )

        manual = collect_manual_base_amount_source_payload(
            **common,
            target_type="BASE_AMOUNT",
            manual_request_id=9,
            manual_processing_token="token",  # noqa: S106 - 테스트용 가짜 토큰
        )
        automatic = collect_automatic_base_amount_source_payload(
            **{**common, "business_type": "CONSTRUCTION"},
            target_type="A_VALUE",
            next_check_at="2026-08-05T00:00:00+09:00",
        )

        fetch_base.assert_called_once()
        fetch_a.assert_called_once()
        self.assertEqual(manual["requestKey"], "backend-canonical-key")
        self.assertEqual(manual["businessType"], "GOODS")
        self.assertEqual(manual["manualCollectionRequestId"], 9)
        self.assertEqual(automatic["sourceOperation"], "A_VALUE")
        self.assertEqual(automatic["nextCheckAt"], "2026-08-05T00:00:00+09:00")
        self.assertNotIn("serviceKey", manual["requestParams"])

        for collector, extra in (
            (
                collect_manual_base_amount_source_payload,
                {"manual_request_id": 9, "manual_processing_token": "token"},
            ),
            (
                collect_automatic_base_amount_source_payload,
                {"next_check_at": "2026-08-05T00:00:00+09:00"},
            ),
        ):
            for business_type, target_type in (
                ("GOODS", "A_VALUE"),
                ("SERVICE", "A_VALUE"),
                ("UNKNOWN", "BASE_AMOUNT"),
                ("CONSTRUCTION", "UNKNOWN"),
                ("CONSTRUCTION", "base_amount"),
                ("CONSTRUCTION", " BASE_AMOUNT"),
                ("CONSTRUCTION", None),
                ("CONSTRUCTION", True),
            ):
                with self.subTest(
                    collector=collector.__name__,
                    business_type=business_type,
                    target_type=target_type,
                ):
                    with self.assertRaises(BaseAmountPayloadError):
                        collector(
                            **{**common, "business_type": business_type},
                            target_type=target_type,
                            **extra,
                        )


if __name__ == "__main__":
    unittest.main()
