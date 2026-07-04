import unittest
from unittest.mock import patch

from mate_pipelines.nara.industry_payloads import (
    INDUSTRY_MASTER_OPERATION,
    IndustryMasterPayloadError,
    build_industry_master_request_metadata,
    build_remaining_industry_master_page_plans,
    collect_industry_master_source_payload,
    get_industry_master_response_num_of_rows,
    get_industry_master_total_count,
    validate_industry_master_num_of_rows,
)


INDUSTRY_PAYLOAD = {
    "response": {
        "header": {"resultCode": "00", "resultMsg": "NORMAL SERVICE."},
        "body": {
            "pageNo": 1,
            "numOfRows": 999,
            "totalCount": 2500,
            "items": [],
        },
    }
}


class IndustryMasterPayloadTests(unittest.TestCase):
    def test_build_industry_master_request_metadata_excludes_service_key(self):
        metadata = build_industry_master_request_metadata(
            snapshot_date="2026-07-04",
            page_no=1,
            num_of_rows=999,
        )

        self.assertEqual(
            metadata,
            {
                "pageNo": 1,
                "numOfRows": 999,
                "type": "json",
                "snapshotDate": "2026-07-04",
            },
        )
        self.assertNotIn("serviceKey", metadata)

    def test_industry_master_response_helpers_read_counts(self):
        self.assertEqual(get_industry_master_total_count(INDUSTRY_PAYLOAD), 2500)
        self.assertEqual(get_industry_master_response_num_of_rows(INDUSTRY_PAYLOAD), 999)

    def test_validate_industry_master_num_of_rows_rejects_unexpected_response_size(self):
        with self.assertRaisesRegex(IndustryMasterPayloadError, "unexpected numOfRows"):
            validate_industry_master_num_of_rows(
                payload_json=INDUSTRY_PAYLOAD,
                requested_num_of_rows=100,
            )

    def test_response_helpers_reject_malformed_payloads(self):
        with self.assertRaisesRegex(IndustryMasterPayloadError, "response object"):
            get_industry_master_total_count({"unexpected": {}})

        with self.assertRaisesRegex(IndustryMasterPayloadError, "body object"):
            get_industry_master_total_count({"response": {"header": {}}})

    def test_build_remaining_industry_master_page_plans_starts_after_first_page(self):
        plans = build_remaining_industry_master_page_plans(
            collection_plan={
                "snapshotDate": "2026-07-04",
                "pageNo": 1,
                "numOfRows": 999,
            },
            first_source_payload={"payloadJson": INDUSTRY_PAYLOAD},
        )

        self.assertEqual(
            plans,
            [
                {"snapshotDate": "2026-07-04", "pageNo": 2, "numOfRows": 999},
                {"snapshotDate": "2026-07-04", "pageNo": 3, "numOfRows": 999},
            ],
        )

    def test_build_remaining_industry_master_page_plans_respects_non_first_start_page(self):
        plans = build_remaining_industry_master_page_plans(
            collection_plan={
                "snapshotDate": "2026-07-04",
                "pageNo": 2,
                "numOfRows": 500,
            },
            first_source_payload={
                "payloadJson": {
                    "response": {
                        "header": {"resultCode": "00"},
                        "body": {"numOfRows": 500, "totalCount": 1300},
                    }
                }
            },
        )

        self.assertEqual(
            plans,
            [{"snapshotDate": "2026-07-04", "pageNo": 3, "numOfRows": 500}],
        )

    def test_build_remaining_industry_master_page_plans_returns_empty_list_when_done(self):
        plans = build_remaining_industry_master_page_plans(
            collection_plan={
                "snapshotDate": "2026-07-04",
                "pageNo": 1,
                "numOfRows": 999,
            },
            first_source_payload={
                "payloadJson": {
                    "response": {
                        "header": {"resultCode": "00"},
                        "body": {"numOfRows": 999, "totalCount": 999},
                    }
                }
            },
        )

        self.assertEqual(plans, [])

    def test_build_remaining_industry_master_page_plans_returns_empty_list_for_zero_total_count(self):
        plans = build_remaining_industry_master_page_plans(
            collection_plan={
                "snapshotDate": "2026-07-04",
                "pageNo": 1,
                "numOfRows": 999,
            },
            first_source_payload={
                "payloadJson": {
                    "response": {
                        "header": {"resultCode": "00"},
                        "body": {"numOfRows": 999, "totalCount": 0},
                    }
                }
            },
        )

        self.assertEqual(plans, [])

    def test_build_remaining_industry_master_page_plans_rejects_missing_payload_object(self):
        with self.assertRaisesRegex(IndustryMasterPayloadError, "payloadJson object"):
            build_remaining_industry_master_page_plans(
                collection_plan={
                    "snapshotDate": "2026-07-04",
                    "pageNo": 1,
                    "numOfRows": 999,
                },
                first_source_payload={"payloadJson": ["not", "object"]},
            )

    @patch("mate_pipelines.nara.industry_payloads.pendulum.now")
    @patch("mate_pipelines.nara.industry_payloads.fetch_industry_master_page")
    def test_collect_industry_master_source_payload_wraps_raw_payload_for_backend(
        self,
        fetch_industry_master_page_mock,
        pendulum_now,
    ):
        fetch_industry_master_page_mock.return_value = INDUSTRY_PAYLOAD
        pendulum_now.return_value.to_iso8601_string.return_value = "2026-07-04T03:20:00+09:00"

        request_payload = collect_industry_master_source_payload(
            nara_base_url="https://example.test/industry",
            service_key="secret-key",
            snapshot_date="2026-07-04",
            page_no=1,
            num_of_rows=999,
            timeout_seconds=10,
        )

        self.assertEqual(request_payload["source"], "NARA")
        self.assertEqual(request_payload["operation"], INDUSTRY_MASTER_OPERATION)
        self.assertEqual(
            request_payload["requestKey"],
            "NARA:getIndstrytyBaseLawrgltInfoList:snapshot=20260704:page=1:rows=999",
        )
        self.assertEqual(request_payload["payloadJson"], INDUSTRY_PAYLOAD)
        self.assertEqual(request_payload["fetchedAt"], "2026-07-04T03:20:00+09:00")
        self.assertNotIn("serviceKey", request_payload["requestParams"])
        fetch_industry_master_page_mock.assert_called_once_with(
            base_url="https://example.test/industry",
            service_key="secret-key",
            page_no=1,
            num_of_rows=999,
            timeout_seconds=10,
        )

    @patch("mate_pipelines.nara.industry_payloads.fetch_industry_master_page")
    def test_collect_industry_master_source_payload_propagates_nara_errors(
        self,
        fetch_industry_master_page_mock,
    ):
        fetch_industry_master_page_mock.side_effect = TimeoutError("nara timeout")

        with self.assertRaisesRegex(TimeoutError, "nara timeout"):
            collect_industry_master_source_payload(
                nara_base_url="https://example.test/industry",
                service_key="secret-key",
                snapshot_date="2026-07-04",
                page_no=1,
                num_of_rows=999,
                timeout_seconds=10,
            )

    @patch("mate_pipelines.nara.industry_payloads.fetch_industry_master_page")
    def test_collect_industry_master_source_payload_rejects_num_of_rows_mismatch(
        self,
        fetch_industry_master_page_mock,
    ):
        fetch_industry_master_page_mock.return_value = {
            "response": {
                "header": {"resultCode": "00"},
                "body": {"numOfRows": 100, "totalCount": 100},
            }
        }

        with self.assertRaisesRegex(IndustryMasterPayloadError, "unexpected numOfRows"):
            collect_industry_master_source_payload(
                nara_base_url="https://example.test/industry",
                service_key="secret-key",
                snapshot_date="2026-07-04",
                page_no=1,
                num_of_rows=999,
                timeout_seconds=10,
            )


if __name__ == "__main__":
    unittest.main()
