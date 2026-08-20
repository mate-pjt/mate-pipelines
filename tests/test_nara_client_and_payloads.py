import unittest
from unittest.mock import Mock, patch

import requests

from mate_pipelines.nara.client import (
    InqryDiv,
    NaraApiError,
    build_base_amount_window_params,
    build_bid_notice_list_params,
    build_industry_master_params,
    build_license_limit_params,
    build_license_limit_window_params,
    build_participation_region_window_params,
    count_nara_response_items,
    fetch_base_amount_bid_notice,
    fetch_base_amount_window_page,
    fetch_bid_notice_list_page,
    fetch_industry_master_page,
    fetch_license_limit_page,
    fetch_license_limit_window_page,
    fetch_participation_region_window_page,
    is_nara_no_data_response,
)
from mate_pipelines.nara.payloads import (
    BID_NOTICE_LIST_OPERATION,
    BidNoticePayloadError,
    build_bid_notice_request_metadata,
    build_remaining_bid_notice_page_plans,
    collect_bid_notice_source_payload,
    get_bid_notice_total_count,
)
from mate_pipelines.remote_errors import RemoteErrorType


QUERY_WINDOW = {
    "collectionMode": "BACKFILL",
    "inqryBgnDt": "202606160000",
    "inqryEndDt": "202606162359",
    "windowStart": "2026-06-16T00:00:00+09:00",
    "windowEnd": "2026-06-16T23:59:59+09:00",
}

SUCCESS_PAYLOAD = {
    "response": {
        "header": {"resultCode": "00", "resultMsg": "NORMAL SERVICE."},
        "body": {"items": []},
    }
}


class FakeResponse:
    def __init__(self, payload, *, status_code=200, json_error=None):
        self.payload = payload
        self.status_code = status_code
        self.json_error = json_error
        self.raise_for_status = Mock()

    def json(self):
        if self.json_error is not None:
            raise self.json_error
        return self.payload


class NaraClientTests(unittest.TestCase):
    @patch("mate_pipelines.nara.client._fetch_nara_json")
    def test_base_amount_transport_is_business_neutral_and_preserves_raw_json(
        self,
        fetch_json,
    ):
        fetch_json.return_value = SUCCESS_PAYLOAD

        params = build_base_amount_window_params(
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=2,
            num_of_rows=999,
        )
        window_payload = fetch_base_amount_window_page(
            base_url="https://example.test/goods-base-amount",
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=2,
            num_of_rows=999,
            timeout_seconds=8,
        )
        detail_payload = fetch_base_amount_bid_notice(
            base_url="https://example.test/service-base-amount",
            service_key="secret-key",
            bid_ntce_no="R26BK00000001",
            page_no=1,
            num_of_rows=999,
            timeout_seconds=9,
        )

        self.assertEqual(
            params,
            {
                "serviceKey": "secret-key",
                "inqryDiv": "1",
                "inqryBgnDt": "202606160000",
                "inqryEndDt": "202606162359",
                "pageNo": 2,
                "numOfRows": 999,
                "type": "json",
            },
        )
        self.assertIs(window_payload, SUCCESS_PAYLOAD)
        self.assertIs(detail_payload, SUCCESS_PAYLOAD)
        self.assertEqual(fetch_json.call_count, 2)
        self.assertEqual(
            fetch_json.call_args_list[0].args,
            (
                "https://example.test/goods-base-amount",
                params,
                8,
            ),
        )
        self.assertEqual(
            fetch_json.call_args_list[1].args,
            (
                "https://example.test/service-base-amount",
                {
                    "serviceKey": "secret-key",
                    "inqryDiv": "2",
                    "bidNtceNo": "R26BK00000001",
                    "pageNo": 1,
                    "numOfRows": 999,
                    "type": "json",
                },
                9,
            ),
        )

    def test_build_bid_notice_list_params_includes_explicit_query_values(self):
        params = build_bid_notice_list_params(
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=2,
            num_of_rows=50,
            inqry_div=InqryDiv.CHANGED_AT,
        )

        self.assertEqual(
            params,
            {
                "serviceKey": "secret-key",
                "inqryDiv": "3",
                "inqryBgnDt": "202606160000",
                "inqryEndDt": "202606162359",
                "pageNo": 2,
                "numOfRows": 50,
                "type": "json",
            },
        )

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_returns_raw_payload_on_success(self, requests_get):
        requests_get.return_value = FakeResponse(SUCCESS_PAYLOAD)

        payload = fetch_bid_notice_list_page(
            base_url="https://example.test/nara",
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=1,
            num_of_rows=100,
            timeout_seconds=7,
        )

        self.assertEqual(payload, SUCCESS_PAYLOAD)
        requests_get.assert_called_once_with(
            "https://example.test/nara",
            params={
                "serviceKey": "secret-key",
                "inqryDiv": "1",
                "inqryBgnDt": "202606160000",
                "inqryEndDt": "202606162359",
                "pageNo": 1,
                "numOfRows": 100,
                "type": "json",
            },
            timeout=7,
        )

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_raises_for_nara_error_response(self, requests_get):
        requests_get.return_value = FakeResponse(
            {
                "response": {
                    "header": {"resultCode": "99", "resultMsg": "SERVICE ERROR"},
                    "body": {},
                }
            }
        )

        with self.assertRaisesRegex(NaraApiError, "resultCode=99"):
            fetch_bid_notice_list_page(
                base_url="https://example.test/nara",
                service_key="secret-key",
                query_window=QUERY_WINDOW,
                page_no=1,
                num_of_rows=100,
            )

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_raises_for_malformed_response(self, requests_get):
        requests_get.return_value = FakeResponse({"unexpected": {}})

        with self.assertRaisesRegex(NaraApiError, "response object"):
            fetch_bid_notice_list_page(
                base_url="https://example.test/nara",
                service_key="secret-key",
                query_window=QUERY_WINDOW,
                page_no=1,
                num_of_rows=100,
            )

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_classifies_timeout(self, requests_get):
        requests_get.side_effect = requests.Timeout(
            "https://nara.test?serviceKey=nara-secret"
        )

        with self.assertRaises(NaraApiError) as raised:
            fetch_bid_notice_list_page(
                base_url="https://example.test/nara",
                service_key="secret-key",
                query_window=QUERY_WINDOW,
                page_no=1,
                num_of_rows=100,
            )

        error = raised.exception
        self.assertEqual(error.remote_system, "NARA")
        self.assertEqual(error.error_type, RemoteErrorType.TIMEOUT)
        self.assertTrue(error.retryable)
        self.assertIsNone(error.http_status)
        self.assertNotIn("nara-secret", str(error))

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_classifies_http_failures(self, requests_get):
        cases = (
            (408, RemoteErrorType.TIMEOUT, True),
            (429, RemoteErrorType.RATE_LIMITED, True),
            (503, RemoteErrorType.REMOTE_SERVER_ERROR, True),
            (400, RemoteErrorType.INVALID_REQUEST, False),
            (401, RemoteErrorType.AUTHENTICATION_ERROR, False),
            (403, RemoteErrorType.AUTHENTICATION_ERROR, False),
        )

        for status_code, error_type, retryable in cases:
            with self.subTest(status_code=status_code):
                requests_get.return_value = FakeResponse({}, status_code=status_code)

                with self.assertRaises(NaraApiError) as raised:
                    fetch_bid_notice_list_page(
                        base_url="https://example.test/nara",
                        service_key="nara-secret",
                        query_window=QUERY_WINDOW,
                        page_no=1,
                        num_of_rows=100,
                    )

                self.assertEqual(raised.exception.error_type, error_type)
                self.assertEqual(raised.exception.retryable, retryable)
                self.assertEqual(raised.exception.http_status, status_code)
                self.assertNotIn("nara-secret", str(raised.exception))

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_classifies_transport_failures(self, requests_get):
        cases = (
            (requests.ConnectionError("nara-secret"), RemoteErrorType.CONNECTION_ERROR),
            (requests.RequestException("nara-secret"), RemoteErrorType.UNKNOWN_REMOTE_ERROR),
        )

        for transport_error, error_type in cases:
            with self.subTest(error_type=error_type):
                requests_get.side_effect = transport_error

                with self.assertRaises(NaraApiError) as raised:
                    fetch_bid_notice_list_page(
                        base_url="https://example.test/nara",
                        service_key="nara-secret",
                        query_window=QUERY_WINDOW,
                        page_no=1,
                        num_of_rows=100,
                    )

                self.assertEqual(raised.exception.error_type, error_type)
                self.assertTrue(raised.exception.retryable)
                self.assertNotIn("nara-secret", str(raised.exception))

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_rejects_invalid_json(self, requests_get):
        requests_get.return_value = FakeResponse(
            None,
            json_error=ValueError("raw payload with nara-secret"),
        )

        with self.assertRaises(NaraApiError) as raised:
            fetch_bid_notice_list_page(
                base_url="https://example.test/nara",
                service_key="nara-secret",
                query_window=QUERY_WINDOW,
                page_no=1,
                num_of_rows=100,
            )

        self.assertEqual(raised.exception.error_type, RemoteErrorType.CONTRACT_ERROR)
        self.assertFalse(raised.exception.retryable)
        self.assertEqual(raised.exception.http_status, 200)
        self.assertNotIn("nara-secret", str(raised.exception))

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_rejects_non_integer_http_status(self, requests_get):
        requests_get.return_value = FakeResponse({}, status_code="200")

        with self.assertRaises(NaraApiError) as raised:
            fetch_bid_notice_list_page(
                base_url="https://example.test/nara",
                service_key="nara-secret",
                query_window=QUERY_WINDOW,
                page_no=1,
                num_of_rows=100,
            )

        self.assertEqual(raised.exception.error_type, RemoteErrorType.CONTRACT_ERROR)
        self.assertFalse(raised.exception.retryable)

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_classifies_nara_result_codes(self, requests_get):
        cases = (
            ("01", RemoteErrorType.REMOTE_SERVER_ERROR, True),
            ("02", RemoteErrorType.REMOTE_SERVER_ERROR, True),
            ("04", RemoteErrorType.REMOTE_SERVER_ERROR, True),
            ("05", RemoteErrorType.TIMEOUT, True),
            ("21", RemoteErrorType.AUTHENTICATION_ERROR, True),
            ("22", RemoteErrorType.RATE_LIMITED, False),
            ("06", RemoteErrorType.INVALID_REQUEST, False),
            ("07", RemoteErrorType.INVALID_REQUEST, False),
            ("08", RemoteErrorType.INVALID_REQUEST, False),
            ("10", RemoteErrorType.INVALID_REQUEST, False),
            ("11", RemoteErrorType.INVALID_REQUEST, False),
            ("12", RemoteErrorType.INVALID_REQUEST, False),
            ("20", RemoteErrorType.AUTHENTICATION_ERROR, False),
            ("30", RemoteErrorType.AUTHENTICATION_ERROR, False),
            ("31", RemoteErrorType.AUTHENTICATION_ERROR, False),
            ("32", RemoteErrorType.AUTHENTICATION_ERROR, False),
            ("33", RemoteErrorType.AUTHENTICATION_ERROR, False),
            ("99", RemoteErrorType.UNKNOWN_REMOTE_ERROR, True),
        )

        for result_code, error_type, retryable in cases:
            with self.subTest(result_code=result_code):
                requests_get.return_value = FakeResponse(
                    {"response": {"header": {"resultCode": result_code}}}
                )

                with self.assertRaises(NaraApiError) as raised:
                    fetch_bid_notice_list_page(
                        base_url="https://example.test/nara",
                        service_key="nara-secret",
                        query_window=QUERY_WINDOW,
                        page_no=1,
                        num_of_rows=100,
                    )

                self.assertEqual(raised.exception.error_type, error_type)
                self.assertEqual(raised.exception.retryable, retryable)
                self.assertEqual(raised.exception.result_code, result_code)

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_accepts_official_no_data_response(self, requests_get):
        no_data_payload = {
            "response": {
                "header": {"resultCode": "03", "resultMsg": "NO DATA"},
                "body": {},
            }
        }
        requests_get.return_value = FakeResponse(no_data_payload)

        payload = fetch_bid_notice_list_page(
            base_url="https://example.test/nara",
            service_key="nara-secret",
            query_window=QUERY_WINDOW,
            page_no=1,
            num_of_rows=100,
        )

        self.assertIs(payload, no_data_payload)
        self.assertTrue(is_nara_no_data_response(payload))
        self.assertEqual(count_nara_response_items(payload), 0)

    def test_count_nara_response_items_handles_empty_and_malformed_shapes(self):
        self.assertEqual(count_nara_response_items(SUCCESS_PAYLOAD), 0)
        self.assertEqual(
            count_nara_response_items(
                {"response": {"body": {"items": {"item": {"id": 1}}}}}
            ),
            1,
        )
        self.assertIsNone(count_nara_response_items({"response": {"body": {}}}))
        self.assertFalse(is_nara_no_data_response({"unexpected": {}}))

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_bid_notice_list_page_rejects_empty_result_code(self, requests_get):
        requests_get.return_value = FakeResponse(
            {"response": {"header": {"resultCode": ""}}}
        )

        with self.assertRaises(NaraApiError) as raised:
            fetch_bid_notice_list_page(
                base_url="https://example.test/nara",
                service_key="nara-secret",
                query_window=QUERY_WINDOW,
                page_no=1,
                num_of_rows=100,
            )

        self.assertEqual(raised.exception.error_type, RemoteErrorType.CONTRACT_ERROR)
        self.assertFalse(raised.exception.retryable)

    def test_build_industry_master_params_includes_explicit_query_values(self):
        params = build_industry_master_params(
            service_key="secret-key",
            page_no=3,
            num_of_rows=999,
        )

        self.assertEqual(
            params,
            {
                "serviceKey": "secret-key",
                "pageNo": 3,
                "numOfRows": 999,
                "type": "json",
            },
        )

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_industry_master_page_returns_raw_payload_on_success(self, requests_get):
        requests_get.return_value = FakeResponse(SUCCESS_PAYLOAD)

        payload = fetch_industry_master_page(
            base_url="https://example.test/industry",
            service_key="secret-key",
            page_no=1,
            num_of_rows=999,
            timeout_seconds=8,
        )

        self.assertEqual(payload, SUCCESS_PAYLOAD)
        requests_get.assert_called_once_with(
            "https://example.test/industry",
            params={
                "serviceKey": "secret-key",
                "pageNo": 1,
                "numOfRows": 999,
                "type": "json",
            },
            timeout=8,
        )

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_industry_master_page_raises_for_nara_error_response(self, requests_get):
        requests_get.return_value = FakeResponse(
            {
                "response": {
                    "header": {"resultCode": "99", "resultMsg": "SERVICE ERROR"},
                    "body": {},
                }
            }
        )

        with self.assertRaisesRegex(NaraApiError, "resultCode=99"):
            fetch_industry_master_page(
                base_url="https://example.test/industry",
                service_key="secret-key",
                page_no=1,
                num_of_rows=999,
            )

    def test_build_license_limit_params_includes_explicit_query_values(self):
        params = build_license_limit_params(
            service_key="secret-key",
            bid_ntce_no="R25BK00937461",
            bid_ntce_ord="000",
            page_no=2,
            num_of_rows=50,
        )

        self.assertEqual(
            params,
            {
                "serviceKey": "secret-key",
                "inqryDiv": "2",
                "bidNtceNo": "R25BK00937461",
                "bidNtceOrd": "000",
                "pageNo": 2,
                "numOfRows": 50,
                "type": "json",
            },
        )

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_license_limit_page_returns_raw_payload_on_success(self, requests_get):
        requests_get.return_value = FakeResponse(SUCCESS_PAYLOAD)

        payload = fetch_license_limit_page(
            base_url="https://example.test/license-limit",
            service_key="secret-key",
            bid_ntce_no="R25BK00937461",
            bid_ntce_ord="000",
            page_no=1,
            num_of_rows=100,
            timeout_seconds=6,
        )

        self.assertEqual(payload, SUCCESS_PAYLOAD)
        requests_get.assert_called_once_with(
            "https://example.test/license-limit",
            params={
                "serviceKey": "secret-key",
                "inqryDiv": "2",
                "bidNtceNo": "R25BK00937461",
                "bidNtceOrd": "000",
                "pageNo": 1,
                "numOfRows": 100,
                "type": "json",
            },
            timeout=6,
        )

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_license_limit_page_raises_for_nara_error_response(self, requests_get):
        requests_get.return_value = FakeResponse(
            {
                "response": {
                    "header": {"resultCode": "99", "resultMsg": "SERVICE ERROR"},
                    "body": {},
                }
            }
        )

        with self.assertRaisesRegex(NaraApiError, "resultCode=99"):
            fetch_license_limit_page(
                base_url="https://example.test/license-limit",
                service_key="secret-key",
                bid_ntce_no="R25BK00937461",
                bid_ntce_ord="000",
                page_no=1,
                num_of_rows=100,
            )

    def test_build_license_limit_window_params_uses_query_window(self):
        params = build_license_limit_window_params(
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=2,
            num_of_rows=100,
        )

        self.assertEqual(
            params,
            {
                "serviceKey": "secret-key",
                "inqryDiv": "1",
                "inqryBgnDt": "202606160000",
                "inqryEndDt": "202606162359",
                "pageNo": 2,
                "numOfRows": 100,
                "type": "json",
            },
        )

    def test_build_participation_region_window_params_uses_exact_contract(self):
        params = build_participation_region_window_params(
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=2,
            num_of_rows=999,
        )

        self.assertEqual(
            params,
            {
                "serviceKey": "secret-key",
                "inqryDiv": "1",
                "inqryBgnDt": "202606160000",
                "inqryEndDt": "202606162359",
                "pageNo": 2,
                "numOfRows": 999,
                "type": "json",
            },
        )

    @patch("mate_pipelines.nara.client._fetch_nara_json")
    def test_fetch_participation_region_window_page_delegates_timeout_and_params(
        self,
        fetch_json,
    ):
        fetch_json.return_value = SUCCESS_PAYLOAD

        result = fetch_participation_region_window_page(
            base_url="https://example.test/regions",
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=3,
            num_of_rows=500,
            timeout_seconds=8,
        )

        self.assertIs(result, SUCCESS_PAYLOAD)
        fetch_json.assert_called_once_with(
            "https://example.test/regions",
            {
                "serviceKey": "secret-key",
                "inqryDiv": "1",
                "inqryBgnDt": "202606160000",
                "inqryEndDt": "202606162359",
                "pageNo": 3,
                "numOfRows": 500,
                "type": "json",
            },
            8,
        )

    @patch("mate_pipelines.nara.client._fetch_nara_json")
    def test_fetch_participation_region_window_page_propagates_remote_error(
        self,
        fetch_json,
    ):
        error = NaraApiError(
            "nara timeout",
            error_type=RemoteErrorType.TIMEOUT,
            retryable=True,
        )
        fetch_json.side_effect = error

        with self.assertRaises(NaraApiError) as raised:
            fetch_participation_region_window_page(
                base_url="https://example.test/regions",
                service_key="secret-key",
                query_window=QUERY_WINDOW,
                page_no=1,
            )

        self.assertIs(raised.exception, error)

    @patch("mate_pipelines.nara.client.requests.get")
    def test_fetch_license_limit_window_page_returns_raw_payload_on_success(self, requests_get):
        requests_get.return_value = FakeResponse(SUCCESS_PAYLOAD)

        payload = fetch_license_limit_window_page(
            base_url="https://example.test/license-limit",
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=1,
            num_of_rows=100,
            timeout_seconds=6,
        )

        self.assertEqual(payload, SUCCESS_PAYLOAD)
        requests_get.assert_called_once_with(
            "https://example.test/license-limit",
            params={
                "serviceKey": "secret-key",
                "inqryDiv": "1",
                "inqryBgnDt": "202606160000",
                "inqryEndDt": "202606162359",
                "pageNo": 1,
                "numOfRows": 100,
                "type": "json",
            },
            timeout=6,
        )


class NaraPayloadTests(unittest.TestCase):
    @staticmethod
    def bid_notice_collection_plan(**overrides):
        plan = {
            "queryWindow": QUERY_WINDOW,
            "inqryDiv": "1",
            "pageNo": 1,
            "numOfRows": 100,
            "collectionRunId": 101,
            "collectionOperation": "BID_NOTICE_LIST",
        }
        plan.update(overrides)
        return plan

    def test_build_remaining_bid_notice_page_plans_covers_page_boundaries(self):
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
                plans = build_remaining_bid_notice_page_plans(
                    self.bid_notice_collection_plan(),
                    {"pageNo": 1, "totalCount": total_count},
                )

                self.assertEqual(
                    [plan["pageNo"] for plan in plans],
                    expected_pages,
                )
                self.assertTrue(
                    all("payloadJson" not in plan for plan in plans)
                )

    def test_build_remaining_bid_notice_page_plans_resumes_after_control_page(self):
        plans = build_remaining_bid_notice_page_plans(
            self.bid_notice_collection_plan(pageNo=2),
            {"pageNo": 2, "totalCount": 301},
        )

        self.assertEqual([plan["pageNo"] for plan in plans], [3, 4])

    def test_build_remaining_bid_notice_page_plans_rejects_invalid_control_values(self):
        invalid_results = (
            {},
            {"pageNo": True, "totalCount": 100},
            {"pageNo": 0, "totalCount": 100},
            {"pageNo": "1", "totalCount": 100},
            {"pageNo": 1},
            {"pageNo": 1, "totalCount": True},
            {"pageNo": 1, "totalCount": -1},
            {"pageNo": 1, "totalCount": "100"},
            {"pageNo": 2, "totalCount": 100},
        )

        for first_page_result in invalid_results:
            with self.subTest(first_page_result=first_page_result):
                with self.assertRaises(BidNoticePayloadError):
                    build_remaining_bid_notice_page_plans(
                        self.bid_notice_collection_plan(),
                        first_page_result,
                    )

    def test_build_remaining_bid_notice_page_plans_rejects_invalid_plan_values(self):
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
                with self.assertRaises(BidNoticePayloadError):
                    build_remaining_bid_notice_page_plans(
                        self.bid_notice_collection_plan(**{field_name: value}),
                        {"pageNo": 1, "totalCount": 101},
                    )

    def test_bid_notice_total_count_rejects_non_integer_or_negative_values(self):
        for invalid_total_count in (None, True, -1, "100", 1.5):
            payload = {
                "response": {
                    "header": {"resultCode": "00"},
                    "body": {"totalCount": invalid_total_count},
                }
            }
            with self.subTest(total_count=invalid_total_count):
                with self.assertRaises(BidNoticePayloadError):
                    get_bid_notice_total_count(payload)

    def test_build_bid_notice_request_metadata_excludes_service_key(self):
        metadata = build_bid_notice_request_metadata(
            query_window=QUERY_WINDOW,
            page_no=1,
            num_of_rows=100,
            inqry_div=InqryDiv.REGISTERED_AT,
        )

        self.assertEqual(
            metadata,
            {
                "inqryDiv": "1",
                "inqryBgnDt": "202606160000",
                "inqryEndDt": "202606162359",
                "pageNo": 1,
                "numOfRows": 100,
            },
        )
        self.assertNotIn("serviceKey", metadata)

    @patch("mate_pipelines.nara.payloads.pendulum.now")
    @patch("mate_pipelines.nara.payloads.fetch_bid_notice_list_page")
    def test_collect_bid_notice_source_payload_wraps_raw_payload_for_backend(
        self,
        fetch_bid_notice_list_page_mock,
        pendulum_now,
    ):
        fetch_bid_notice_list_page_mock.return_value = SUCCESS_PAYLOAD
        pendulum_now.return_value.to_iso8601_string.return_value = "2026-06-16T12:00:00+09:00"

        request_payload = collect_bid_notice_source_payload(
            nara_base_url="https://example.test/nara",
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=1,
            num_of_rows=100,
            inqry_div="1",
            timeout_seconds=10,
        )

        self.assertEqual(request_payload["source"], "NARA")
        self.assertEqual(request_payload["operation"], BID_NOTICE_LIST_OPERATION)
        self.assertEqual(request_payload["collectionMode"], "BACKFILL")
        self.assertEqual(
            request_payload["requestKey"],
            "NARA:GET_BID_PBLANC_LIST_INFO_CNSTWK:"
            "div=1:from=202606160000:to=202606162359:page=1:rows=100",
        )
        self.assertEqual(request_payload["payloadJson"], SUCCESS_PAYLOAD)
        self.assertEqual(request_payload["fetchedAt"], "2026-06-16T12:00:00+09:00")
        self.assertNotIn("serviceKey", request_payload["requestParams"])
        fetch_bid_notice_list_page_mock.assert_called_once_with(
            base_url="https://example.test/nara",
            service_key="secret-key",
            query_window=QUERY_WINDOW,
            page_no=1,
            num_of_rows=100,
            inqry_div=InqryDiv.REGISTERED_AT,
            timeout_seconds=10,
        )


if __name__ == "__main__":
    unittest.main()
