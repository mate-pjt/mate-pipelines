import unittest

from unittest.mock import patch

from mate_pipelines.nara.license_limit_payloads import (
    LICENSE_LIMIT_OPERATION,
    WINDOW_REQUEST_SCOPE,
    LicenseLimitPayloadError,
    build_license_limit_window_request_metadata,
    build_license_limit_request_metadata,
    build_remaining_license_limit_page_plans,
    build_remaining_license_limit_window_page_plans,
    collect_license_limit_source_payload,
    collect_license_limit_window_source_payload,
    get_license_limit_total_count,
)


LICENSE_LIMIT_PAYLOAD = {
    "response": {
        "header": {"resultCode": "00", "resultMsg": "NORMAL SERVICE."},
        "body": {
            "pageNo": 1,
            "numOfRows": 100,
            "totalCount": 250,
            "items": [],
        },
    }
}


def build_source_payload(
    bid_ntce_no: str = "20260700001",
    bid_ntce_ord: str = "00",
    page_no: int = 1,
    num_of_rows: int = 100,
    total_count: int = 250,
) -> dict[str, object]:
    return {
        "bidNtceNo": bid_ntce_no,
        "bidNtceOrd": bid_ntce_ord,
        "requestParams": {
            "pageNo": page_no,
            "numOfRows": num_of_rows,
        },
        "payloadJson": {
            "response": {
                "header": {"resultCode": "00"},
                "body": {
                    "pageNo": page_no,
                    "numOfRows": num_of_rows,
                    "totalCount": total_count,
                    "items": [],
                },
            }
        },
    }


class LicenseLimitPayloadTests(unittest.TestCase):
    @staticmethod
    def license_limit_window_plan(**overrides):
        plan = {
            "queryWindow": {
                "collectionMode": "INCREMENTAL",
                "inqryBgnDt": "202607080300",
                "inqryEndDt": "202607080329",
            },
            "inqryDiv": "1",
            "pageNo": 1,
            "numOfRows": 100,
            "collectionRunId": 101,
            "collectionOperation": "LICENSE_LIMIT",
        }
        plan.update(overrides)
        return plan

    def test_build_license_limit_request_metadata_excludes_service_key(self):
        metadata = build_license_limit_request_metadata(
            bid_ntce_no="R25BK00937461",
            bid_ntce_ord="000",
            page_no=1,
            num_of_rows=100,
        )

        self.assertEqual(
            metadata,
            {
                "inqryDiv": "2",
                "bidNtceNo": "R25BK00937461",
                "bidNtceOrd": "000",
                "pageNo": 1,
                "numOfRows": 100,
                "type": "json",
            },
        )
        self.assertNotIn("serviceKey", metadata)

    def test_build_license_limit_window_request_metadata_excludes_service_key(self):
        metadata = build_license_limit_window_request_metadata(
            query_window={
                "inqryBgnDt": "202607080300",
                "inqryEndDt": "202607080329",
            },
            page_no=1,
            num_of_rows=100,
        )

        self.assertEqual(
            metadata,
            {
                "inqryDiv": "1",
                "inqryBgnDt": "202607080300",
                "inqryEndDt": "202607080329",
                "pageNo": 1,
                "numOfRows": 100,
                "type": "json",
            },
        )
        self.assertNotIn("serviceKey", metadata)

    def test_license_limit_response_helper_reads_total_count(self):
        self.assertEqual(get_license_limit_total_count(LICENSE_LIMIT_PAYLOAD), 250)

    def test_license_limit_total_count_rejects_non_integer_or_negative_values(self):
        for invalid_total_count in (None, True, -1, "100", 1.5):
            payload = {
                "response": {
                    "header": {"resultCode": "00"},
                    "body": {"totalCount": invalid_total_count},
                }
            }
            with self.subTest(total_count=invalid_total_count):
                with self.assertRaises(LicenseLimitPayloadError):
                    get_license_limit_total_count(payload)

    def test_build_remaining_license_limit_page_plans_starts_after_first_page(self):
        plans = build_remaining_license_limit_page_plans([build_source_payload()])

        self.assertEqual(
            plans,
            [
                {
                    "bidNtceNo": "20260700001",
                    "bidNtceOrd": "00",
                    "pageNo": 2,
                    "numOfRows": 100,
                },
                {
                    "bidNtceNo": "20260700001",
                    "bidNtceOrd": "00",
                    "pageNo": 3,
                    "numOfRows": 100,
                },
            ],
        )

    def test_build_remaining_license_limit_page_plans_returns_empty_when_done(self):
        plans = build_remaining_license_limit_page_plans(
            [build_source_payload(total_count=100)]
        )

        self.assertEqual(plans, [])

    def test_build_remaining_license_limit_page_plans_returns_empty_for_zero_total_count(self):
        plans = build_remaining_license_limit_page_plans(
            [build_source_payload(total_count=0)]
        )

        self.assertEqual(plans, [])

    def test_build_remaining_license_limit_page_plans_handles_multiple_notices(self):
        plans = build_remaining_license_limit_page_plans(
            [
                build_source_payload(
                    bid_ntce_no="20260700001",
                    bid_ntce_ord="00",
                    total_count=100,
                ),
                build_source_payload(
                    bid_ntce_no="20260700002",
                    bid_ntce_ord="01",
                    total_count=201,
                ),
            ]
        )

        self.assertEqual(
            plans,
            [
                {
                    "bidNtceNo": "20260700002",
                    "bidNtceOrd": "01",
                    "pageNo": 2,
                    "numOfRows": 100,
                },
                {
                    "bidNtceNo": "20260700002",
                    "bidNtceOrd": "01",
                    "pageNo": 3,
                    "numOfRows": 100,
                },
            ],
        )

    def test_build_remaining_license_limit_window_page_plans_uses_same_collection_context(self):
        query_window = {
            "collectionMode": "INCREMENTAL",
            "inqryBgnDt": "202607080300",
            "inqryEndDt": "202607080329",
            "windowStart": "2026-07-08T03:00:00+09:00",
            "windowEnd": "2026-07-08T03:29:59+09:00",
        }

        plans = build_remaining_license_limit_window_page_plans(
            collection_plan={
                "queryWindow": query_window,
                "inqryDiv": "1",
                "pageNo": 1,
                "numOfRows": 100,
                "collectionRunId": 101,
                "collectionOperation": "LICENSE_LIMIT",
            },
            first_page_result={"pageNo": 1, "totalCount": 201},
        )

        self.assertEqual(
            plans,
            [
                {
                    "queryWindow": query_window,
                    "inqryDiv": "1",
                    "pageNo": 2,
                    "numOfRows": 100,
                    "collectionRunId": 101,
                    "collectionOperation": "LICENSE_LIMIT",
                },
                {
                    "queryWindow": query_window,
                    "inqryDiv": "1",
                    "pageNo": 3,
                    "numOfRows": 100,
                    "collectionRunId": 101,
                    "collectionOperation": "LICENSE_LIMIT",
                },
            ],
        )

    def test_build_remaining_license_limit_window_page_plans_covers_boundaries(self):
        expected_pages_by_total_count = {
            0: [],
            1: [],
            100: [],
            101: [2],
            200: [2],
            201: [2, 3],
        }

        for total_count, expected_pages in expected_pages_by_total_count.items():
            with self.subTest(total_count=total_count):
                plans = build_remaining_license_limit_window_page_plans(
                    self.license_limit_window_plan(),
                    {"pageNo": 1, "totalCount": total_count},
                )

                self.assertEqual(
                    [plan["pageNo"] for plan in plans],
                    expected_pages,
                )
                self.assertTrue(
                    all("payloadJson" not in plan for plan in plans)
                )

    def test_build_remaining_license_limit_window_page_plans_rejects_invalid_values(self):
        invalid_results = (
            {},
            {"pageNo": True, "totalCount": 100},
            {"pageNo": 0, "totalCount": 100},
            {"pageNo": 1},
            {"pageNo": 1, "totalCount": True},
            {"pageNo": 1, "totalCount": -1},
            {"pageNo": 1, "totalCount": "100"},
            {"pageNo": 2, "totalCount": 100},
        )

        for first_page_result in invalid_results:
            with self.subTest(first_page_result=first_page_result):
                with self.assertRaises(LicenseLimitPayloadError):
                    build_remaining_license_limit_window_page_plans(
                        self.license_limit_window_plan(),
                        first_page_result,
                    )

        invalid_plan_fields = (
            ("queryWindow", []),
            ("pageNo", True),
            ("pageNo", 0),
            ("numOfRows", True),
            ("numOfRows", 0),
            ("numOfRows", "100"),
            ("collectionRunId", True),
            ("collectionRunId", 0),
            ("collectionOperation", ""),
            ("collectionOperation", None),
        )

        for field_name, value in invalid_plan_fields:
            with self.subTest(field_name=field_name, value=value):
                with self.assertRaises(LicenseLimitPayloadError):
                    build_remaining_license_limit_window_page_plans(
                        self.license_limit_window_plan(**{field_name: value}),
                        {"pageNo": 1, "totalCount": 101},
                    )

    def test_build_remaining_license_limit_page_plans_rejects_missing_payload(self):
        with self.assertRaisesRegex(LicenseLimitPayloadError, "payloadJson object"):
            build_remaining_license_limit_page_plans(
                [
                    {
                        "bidNtceNo": "20260700001",
                        "bidNtceOrd": "00",
                        "requestParams": {"pageNo": 1, "numOfRows": 100},
                    }
                ]
            )

    def test_build_remaining_license_limit_page_plans_rejects_missing_notice_id(self):
        payload = build_source_payload()
        payload["bidNtceNo"] = ""

        with self.assertRaisesRegex(LicenseLimitPayloadError, "bidNtceNo"):
            build_remaining_license_limit_page_plans([payload])

    def test_license_limit_response_helper_rejects_malformed_payload(self):
        with self.assertRaisesRegex(LicenseLimitPayloadError, "response object"):
            get_license_limit_total_count({"unexpected": {}})

        with self.assertRaisesRegex(LicenseLimitPayloadError, "body object"):
            get_license_limit_total_count({"response": {"header": {}}})

    @patch("mate_pipelines.nara.license_limit_payloads.pendulum.now")
    @patch("mate_pipelines.nara.license_limit_payloads.fetch_license_limit_page")
    def test_collect_license_limit_source_payload_wraps_raw_payload_for_backend(
        self,
        fetch_license_limit_page_mock,
        pendulum_now,
    ):
        fetch_license_limit_page_mock.return_value = LICENSE_LIMIT_PAYLOAD
        pendulum_now.return_value.to_iso8601_string.return_value = "2026-07-06T03:40:00+09:00"

        request_payload = collect_license_limit_source_payload(
            nara_base_url="https://example.test/license-limit",
            service_key="secret-key",
            bid_ntce_no="R25BK00937461",
            bid_ntce_ord="000",
            page_no=1,
            num_of_rows=100,
            timeout_seconds=10,
        )

        self.assertEqual(request_payload["source"], "NARA")
        self.assertEqual(request_payload["operation"], LICENSE_LIMIT_OPERATION)
        self.assertEqual(request_payload["bidNtceNo"], "R25BK00937461")
        self.assertEqual(request_payload["bidNtceOrd"], "000")
        self.assertEqual(
            request_payload["requestKey"],
            "NARA:getBidPblancListInfoLicenseLimit:"
            "bidNtceNo=R25BK00937461:bidNtceOrd=000:page=1:rows=100",
        )
        self.assertEqual(request_payload["payloadJson"], LICENSE_LIMIT_PAYLOAD)
        self.assertEqual(request_payload["fetchedAt"], "2026-07-06T03:40:00+09:00")
        self.assertNotIn("serviceKey", request_payload["requestParams"])
        fetch_license_limit_page_mock.assert_called_once_with(
            base_url="https://example.test/license-limit",
            service_key="secret-key",
            bid_ntce_no="R25BK00937461",
            bid_ntce_ord="000",
            page_no=1,
            num_of_rows=100,
            timeout_seconds=10,
        )

    @patch("mate_pipelines.nara.license_limit_payloads.pendulum.now")
    @patch("mate_pipelines.nara.license_limit_payloads.fetch_license_limit_window_page")
    def test_collect_license_limit_window_source_payload_wraps_collection_run_metadata(
        self,
        fetch_license_limit_window_page_mock,
        pendulum_now,
    ):
        fetch_license_limit_window_page_mock.return_value = LICENSE_LIMIT_PAYLOAD
        pendulum_now.return_value.to_iso8601_string.return_value = "2026-07-08T03:40:00+09:00"
        query_window = {
            "collectionMode": "INCREMENTAL",
            "inqryBgnDt": "202607080300",
            "inqryEndDt": "202607080329",
        }

        request_payload = collect_license_limit_window_source_payload(
            nara_base_url="https://example.test/license-limit",
            service_key="secret-key",
            query_window=query_window,
            page_no=1,
            num_of_rows=100,
            timeout_seconds=10,
            collection_run_id=101,
            collection_operation="LICENSE_LIMIT",
        )

        self.assertEqual(request_payload["source"], "NARA")
        self.assertEqual(request_payload["operation"], LICENSE_LIMIT_OPERATION)
        self.assertEqual(request_payload["requestScope"], WINDOW_REQUEST_SCOPE)
        self.assertEqual(request_payload["collectionRunId"], 101)
        self.assertEqual(request_payload["collectionOperation"], "LICENSE_LIMIT")
        self.assertEqual(
            request_payload["requestKey"],
            "NARA:getBidPblancListInfoLicenseLimit:"
            "scope=WINDOW:from=202607080300:to=202607080329:page=1:rows=100",
        )
        self.assertNotIn("serviceKey", request_payload["requestParams"])
        fetch_license_limit_window_page_mock.assert_called_once()

    @patch("mate_pipelines.nara.license_limit_payloads.fetch_license_limit_page")
    def test_collect_license_limit_source_payload_propagates_nara_errors(
        self,
        fetch_license_limit_page_mock,
    ):
        fetch_license_limit_page_mock.side_effect = TimeoutError("nara timeout")

        with self.assertRaisesRegex(TimeoutError, "nara timeout"):
            collect_license_limit_source_payload(
                nara_base_url="https://example.test/license-limit",
                service_key="secret-key",
                bid_ntce_no="R25BK00937461",
                bid_ntce_ord="000",
                page_no=1,
                num_of_rows=100,
                timeout_seconds=10,
            )


if __name__ == "__main__":
    unittest.main()
