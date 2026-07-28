import unittest
from unittest.mock import patch

from mate_pipelines.nara.participation_region_payloads import (
    PARTICIPATION_REGION_OPERATION,
    WINDOW_REQUEST_SCOPE,
    ParticipationRegionPayloadError,
    build_participation_region_window_request_metadata,
    build_remaining_participation_region_page_plans,
    collect_participation_region_window_source_payload,
    get_participation_region_total_count,
)


QUERY_WINDOW = {
    "collectionMode": "INCREMENTAL",
    "inqryBgnDt": "202607180000",
    "inqryEndDt": "202607180029",
    "windowStart": "2026-07-18T00:00:00+09:00",
    "windowEnd": "2026-07-18T00:29:59+09:00",
}


def source_payload(total_count=2000):
    return {
        "response": {
            "header": {"resultCode": "00", "resultMsg": "NORMAL SERVICE."},
            "body": {
                "pageNo": 1,
                "numOfRows": 999,
                "totalCount": total_count,
                "items": [],
            },
        }
    }


class ParticipationRegionPayloadTests(unittest.TestCase):
    @staticmethod
    def collection_plan(**overrides):
        plan = {
            "queryWindow": QUERY_WINDOW,
            "inqryDiv": "1",
            "pageNo": 1,
            "numOfRows": 999,
            "collectionRunId": 101,
            "collectionOperation": "PARTICIPATION_REGION",
        }
        plan.update(overrides)
        return plan

    def test_window_request_metadata_matches_backend_contract_without_secret(self):
        metadata = build_participation_region_window_request_metadata(
            query_window=QUERY_WINDOW,
            page_no=2,
            num_of_rows=999,
        )

        self.assertEqual(
            metadata,
            {
                "inqryDiv": "1",
                "inqryBgnDt": "202607180000",
                "inqryEndDt": "202607180029",
                "pageNo": 2,
                "numOfRows": 999,
                "type": "json",
            },
        )
        self.assertNotIn("serviceKey", metadata)

    def test_total_count_accepts_non_negative_integer_and_official_no_data(self):
        self.assertEqual(get_participation_region_total_count(source_payload(0)), 0)
        self.assertEqual(get_participation_region_total_count(source_payload(2000)), 2000)
        self.assertEqual(
            get_participation_region_total_count(
                {"response": {"header": {"resultCode": "03"}}}
            ),
            0,
        )

    def test_total_count_rejects_malformed_shapes_and_values(self):
        malformed_payloads = (
            {},
            {"response": []},
            {"response": {"header": {"resultCode": "00"}}},
            source_payload(None),
            source_payload(True),
            source_payload(-1),
            source_payload("2000"),
            source_payload(1.5),
        )

        for payload in malformed_payloads:
            with self.subTest(payload=payload):
                with self.assertRaises(ParticipationRegionPayloadError):
                    get_participation_region_total_count(payload)

    def test_remaining_page_plans_cover_boundaries_without_raw_payload(self):
        expected_pages = {
            0: [],
            1: [],
            999: [],
            1000: [2],
            1998: [2],
            1999: [2, 3],
        }

        for total_count, pages in expected_pages.items():
            with self.subTest(total_count=total_count):
                plans = build_remaining_participation_region_page_plans(
                    self.collection_plan(),
                    {"pageNo": 1, "totalCount": total_count},
                )

                self.assertEqual([plan["pageNo"] for plan in plans], pages)
                self.assertTrue(all("payloadJson" not in plan for plan in plans))
                self.assertTrue(all(plan["queryWindow"] is QUERY_WINDOW for plan in plans))

    def test_remaining_page_plans_resume_after_control_page(self):
        plans = build_remaining_participation_region_page_plans(
            self.collection_plan(pageNo=2),
            {"pageNo": 2, "totalCount": 3997},
        )

        self.assertEqual([plan["pageNo"] for plan in plans], [3, 4, 5])

    def test_remaining_page_plans_reject_invalid_control_and_plan_values(self):
        invalid_results = (
            {},
            {"pageNo": True, "totalCount": 1},
            {"pageNo": 0, "totalCount": 1},
            {"pageNo": "1", "totalCount": 1},
            {"pageNo": 1},
            {"pageNo": 1, "totalCount": True},
            {"pageNo": 1, "totalCount": -1},
            {"pageNo": 1, "totalCount": "1"},
            {"pageNo": 2, "totalCount": 1},
        )
        for result in invalid_results:
            with self.subTest(result=result):
                with self.assertRaises(ParticipationRegionPayloadError):
                    build_remaining_participation_region_page_plans(
                        self.collection_plan(), result
                    )

        invalid_plan_fields = (
            ("queryWindow", None),
            ("queryWindow", []),
            ("pageNo", True),
            ("pageNo", 0),
            ("numOfRows", True),
            ("numOfRows", 0),
            ("numOfRows", "999"),
            ("collectionRunId", True),
            ("collectionRunId", 0),
            ("collectionOperation", ""),
            ("collectionOperation", None),
        )
        for field_name, value in invalid_plan_fields:
            with self.subTest(field_name=field_name, value=value):
                with self.assertRaises(ParticipationRegionPayloadError):
                    build_remaining_participation_region_page_plans(
                        self.collection_plan(**{field_name: value}),
                        {"pageNo": 1, "totalCount": 1000},
                    )

    @patch("mate_pipelines.nara.participation_region_payloads.pendulum.now")
    @patch(
        "mate_pipelines.nara.participation_region_payloads."
        "fetch_participation_region_window_page"
    )
    def test_collect_window_payload_matches_backend_envelope_and_request_key(
        self,
        fetch_page,
        pendulum_now,
    ):
        payload_json = source_payload()
        fetch_page.return_value = payload_json
        pendulum_now.return_value.to_iso8601_string.return_value = (
            "2026-07-18T00:30:02+09:00"
        )

        result = collect_participation_region_window_source_payload(
            nara_base_url="https://example.test/regions",
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=1,
            num_of_rows=999,
            timeout_seconds=7,
            collection_run_id=101,
            collection_operation="PARTICIPATION_REGION",
        )

        self.assertEqual(
            result,
            {
                "source": "NARA",
                "operation": PARTICIPATION_REGION_OPERATION,
                "requestKey": (
                    "NARA:getBidPblancListInfoPrtcptPsblRgn:"
                    "div=1:from=202607180000:to=202607180029:page=1:rows=999"
                ),
                "requestParams": {
                    "inqryDiv": "1",
                    "inqryBgnDt": "202607180000",
                    "inqryEndDt": "202607180029",
                    "pageNo": 1,
                    "numOfRows": 999,
                    "type": "json",
                },
                "payloadJson": payload_json,
                "fetchedAt": "2026-07-18T00:30:02+09:00",
                "requestScope": WINDOW_REQUEST_SCOPE,
                "collectionRunId": 101,
                "collectionOperation": "PARTICIPATION_REGION",
            },
        )
        self.assertTrue(
            {"serviceKey", "collectionMode", "bidNtceNo", "bidNtceOrd"}.isdisjoint(
                result
            )
        )
        fetch_page.assert_called_once_with(
            base_url="https://example.test/regions",
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=1,
            num_of_rows=999,
            inqry_div=fetch_page.call_args.kwargs["inqry_div"],
            timeout_seconds=7,
        )

    @patch(
        "mate_pipelines.nara.participation_region_payloads."
        "fetch_participation_region_window_page"
    )
    def test_collect_window_payload_propagates_nara_errors(self, fetch_page):
        fetch_page.side_effect = RuntimeError("nara unavailable")

        with self.assertRaisesRegex(RuntimeError, "nara unavailable"):
            collect_participation_region_window_source_payload(
                nara_base_url="https://example.test/regions",
                service_key="secret-key",
                query_window=QUERY_WINDOW,
                page_no=1,
                num_of_rows=999,
                timeout_seconds=7,
                collection_run_id=101,
                collection_operation="PARTICIPATION_REGION",
            )


if __name__ == "__main__":
    unittest.main()
