import unittest
from unittest.mock import patch

from mate_pipelines.nara.base_amount_payloads import (
    BaseAmountPayloadError,
    build_base_amount_bid_notice_request_metadata,
    build_base_amount_window_request_metadata,
    build_remaining_base_amount_window_page_plans,
    collect_automatic_base_amount_source_payload,
    collect_base_amount_window_source_payload,
    collect_manual_base_amount_source_payload,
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
    @patch("mate_pipelines.nara.base_amount_payloads.fetch_construction_base_amount_window_page")
    def test_window_envelope_has_deterministic_key_and_untouched_payload(self, fetch, now):
        raw = nara_payload(1000)
        fetch.return_value = raw
        now.return_value.to_iso8601_string.return_value = "2026-08-05T00:10:00+09:00"

        first = collect_base_amount_window_source_payload(
            "https://nara.test/base", "secret", WINDOW, 1, 999, 8, 101
        )
        second = collect_base_amount_window_source_payload(
            "https://nara.test/base", "secret", WINDOW, 1, 999, 8, 101
        )

        self.assertEqual(first["requestKey"], second["requestKey"])
        self.assertIs(first["payload"], raw)
        self.assertEqual(first["sourceOperation"], "BASE_AMOUNT")
        self.assertEqual(first["requestScope"], "WINDOW")
        self.assertNotIn("serviceKey", first["requestParams"])

    @patch("mate_pipelines.nara.base_amount_payloads.fetch_bid_price_calculation_a_bid_notice")
    @patch("mate_pipelines.nara.base_amount_payloads.fetch_construction_base_amount_bid_notice")
    def test_manual_and_automatic_dispatch_by_target_type(self, fetch_base, fetch_a):
        fetch_base.return_value = nara_payload()
        fetch_a.return_value = nara_payload()
        common = dict(
            construction_base_amount_url="https://nara.test/base",
            bid_price_calculation_a_url="https://nara.test/a",
            service_key="secret",
            bid_ntce_no="20260805001",
            bid_ntce_ord="00",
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
            manual_processing_token="token",
        )
        automatic = collect_automatic_base_amount_source_payload(
            **common,
            target_type="A_VALUE",
            next_check_at="2026-08-05T00:00:00+09:00",
        )

        fetch_base.assert_called_once()
        fetch_a.assert_called_once()
        self.assertEqual(manual["requestKey"], "backend-canonical-key")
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
            with self.subTest(collector=collector.__name__):
                with self.assertRaises(BaseAmountPayloadError):
                    collector(**common, target_type="UNKNOWN", **extra)


if __name__ == "__main__":
    unittest.main()
