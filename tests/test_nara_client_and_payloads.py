import unittest
from unittest.mock import Mock, patch

import requests

from mate_pipelines.nara.client import (
    InqryDiv,
    NaraApiError,
    build_bid_notice_list_params,
    build_industry_master_params,
    build_license_limit_params,
    build_license_limit_window_params,
    fetch_bid_notice_list_page,
    fetch_industry_master_page,
    fetch_license_limit_page,
    fetch_license_limit_window_page,
)
from mate_pipelines.nara.payloads import (
    BID_NOTICE_LIST_OPERATION,
    build_bid_notice_request_metadata,
    collect_bid_notice_source_payload,
)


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
    def __init__(self, payload):
        self.payload = payload
        self.raise_for_status = Mock()

    def json(self):
        return self.payload


class NaraClientTests(unittest.TestCase):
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
    def test_fetch_bid_notice_list_page_propagates_timeout(self, requests_get):
        requests_get.side_effect = requests.Timeout("timed out")

        with self.assertRaises(requests.Timeout):
            fetch_bid_notice_list_page(
                base_url="https://example.test/nara",
                service_key="secret-key",
                query_window=QUERY_WINDOW,
                page_no=1,
                num_of_rows=100,
            )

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
