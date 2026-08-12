import os
import unittest
from unittest.mock import patch

from mate_pipelines.nara.bid_notice_sources import BidNoticeBusinessType
from mate_pipelines.nara.bid_result_client import (
    fetch_bid_result_execution_page,
    fetch_bid_result_notice_page,
    fetch_bid_result_window_page,
)
from mate_pipelines.nara.bid_result_sources import (
    BID_RESULT_SOURCE_CONFIGS,
    BidResultSourcePurpose,
    get_bid_result_source_config,
    get_bid_result_source_config_by_operation,
    load_bid_result_client_settings,
    validate_bid_result_service_base_url,
)


BASE_URL = "https://apis.data.go.kr/1230000/as/ScsbidInfoService"


class BidResultSourceContractTests(unittest.TestCase):
    def test_all_twelve_source_operations_are_unique_and_resolvable(self):
        self.assertEqual(len(BID_RESULT_SOURCE_CONFIGS), 12)
        self.assertEqual(
            len({config.source_operation for config in BID_RESULT_SOURCE_CONFIGS}), 12
        )
        self.assertEqual(
            len({config.operation_path for config in BID_RESULT_SOURCE_CONFIGS}), 12
        )
        for config in BID_RESULT_SOURCE_CONFIGS:
            with self.subTest(source_operation=config.source_operation):
                self.assertIs(
                    get_bid_result_source_config_by_operation(config.source_operation),
                    config,
                )

    def test_common_execution_sources_do_not_change_by_business_type(self):
        for purpose in (
            BidResultSourcePurpose.PARTICIPANT,
            BidResultSourcePurpose.FAILING,
            BidResultSourcePurpose.REBID,
        ):
            configs = {
                get_bid_result_source_config(purpose, business)
                for business in BidNoticeBusinessType
            }
            self.assertEqual(len(configs), 1)

    def test_only_exact_official_https_base_url_is_allowed(self):
        validate_bid_result_service_base_url(BASE_URL)
        validate_bid_result_service_base_url(BASE_URL + "/")
        invalid = (
            "http://apis.data.go.kr/1230000/as/ScsbidInfoService",
            "https://evil.example/1230000/as/ScsbidInfoService",
            "https://apis.data.go.kr:443/1230000/as/ScsbidInfoService",
            "https://user@apis.data.go.kr/1230000/as/ScsbidInfoService",
            BASE_URL + "/extra",
            BASE_URL + "?serviceKey=secret",
            BASE_URL + "#fragment",
        )
        for value in invalid:
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate_bid_result_service_base_url(value)

    @patch.dict(os.environ, {}, clear=False)
    def test_settings_reject_bool_like_float_and_out_of_range_numbers(self):
        cases = (
            ("NARA_BID_RESULT_NUM_OF_ROWS", "True"),
            ("NARA_BID_RESULT_NUM_OF_ROWS", "1.5"),
            ("NARA_BID_RESULT_NUM_OF_ROWS", "0"),
            ("NARA_BID_RESULT_NUM_OF_ROWS", "1000"),
            ("NARA_BID_RESULT_HTTP_TIMEOUT_SECONDS", "0"),
        )
        for name, value in cases:
            with self.subTest(name=name, value=value):
                with patch.dict(os.environ, {name: value}, clear=False):
                    with self.assertRaises(ValueError):
                        load_bid_result_client_settings()


class BidResultNaraClientTests(unittest.TestCase):
    @patch("mate_pipelines.nara.bid_result_client.fetch_nara_json")
    def test_window_request_is_exact_and_secret_is_not_returned(self, fetch):
        raw = {"response": {"body": {"totalCount": 0}}}
        fetch.return_value = raw
        page = fetch_bid_result_window_page(
            service_base_url=BASE_URL,
            service_key="secret",
            business_type="GOODS",
            query_window={"inqryBgnDt": "202608110000", "inqryEndDt": "202608112359"},
            page_no=2,
            num_of_rows=999,
            timeout_seconds=8,
        )
        self.assertIs(page.payload_json, raw)
        self.assertEqual(page.business_type, BidNoticeBusinessType.GOODS)
        self.assertEqual(page.request_params["inqryDiv"], "1")
        self.assertNotIn("serviceKey", page.request_params)
        called_params = fetch.call_args.args[1]
        self.assertEqual(called_params["serviceKey"], "secret")
        self.assertEqual(called_params["pageNo"], 2)

    @patch("mate_pipelines.nara.bid_result_client.fetch_nara_json", return_value={})
    def test_notice_scope_uses_distinct_query_divisions(self, fetch):
        award = fetch_bid_result_notice_page(
            purpose="FINAL_AWARD", service_base_url=BASE_URL, service_key="key",
            business_type="CONSTRUCTION", bid_ntce_no="20260811001",
            page_no=1, num_of_rows=999, timeout_seconds=10,
        )
        reserve = fetch_bid_result_notice_page(
            purpose="RESERVE_PRICE", service_base_url=BASE_URL, service_key="key",
            business_type="CONSTRUCTION", bid_ntce_no="20260811001",
            page_no=1, num_of_rows=999, timeout_seconds=10,
        )
        self.assertEqual(award.request_params["inqryDiv"], "4")
        self.assertEqual(reserve.request_params["inqryDiv"], "2")

    @patch("mate_pipelines.nara.bid_result_client.fetch_nara_json", return_value={})
    def test_execution_scope_preserves_classification_and_rebid_identity(self, fetch):
        page = fetch_bid_result_execution_page(
            purpose="REBID", service_base_url=BASE_URL, service_key="key",
            business_type="SERVICE", bid_ntce_no="20260811001", bid_ntce_ord="03",
            bid_clsfc_no="46", request_rbid_no="07", page_no=1,
            num_of_rows=999, timeout_seconds=10,
        )
        self.assertEqual(
            dict(page.request_params),
            {"bidNtceNo": "20260811001", "bidNtceOrd": "03", "bidClsfcNo": "46",
             "rbidNo": "07", "pageNo": 1, "numOfRows": 999, "type": "json"},
        )

    def test_request_validation_rejects_wrong_scope_and_scalar_edges(self):
        common = dict(
            service_base_url=BASE_URL, service_key="key", business_type="GOODS",
            bid_ntce_no="20260811001", page_no=1, num_of_rows=999,
            timeout_seconds=10,
        )
        for override in (
            {"page_no": True}, {"page_no": 0}, {"num_of_rows": 0},
            {"num_of_rows": 1000}, {"timeout_seconds": False},
            {"bid_ntce_no": "   "},
        ):
            with self.subTest(override=override), self.assertRaises(ValueError):
                fetch_bid_result_notice_page(purpose="FINAL_AWARD", **{**common, **override})
        with self.assertRaises(ValueError):
            fetch_bid_result_notice_page(purpose="PARTICIPANT", **common)

    def test_window_rejects_invalid_dates_order_and_missing_timezone_shape(self):
        windows = (
            {"inqryBgnDt": "202602300000", "inqryEndDt": "202603010000"},
            {"inqryBgnDt": "202608120001", "inqryEndDt": "202608120000"},
            {"inqryBgnDt": "20260812000", "inqryEndDt": "202608120001"},
            {"inqryBgnDt": "", "inqryEndDt": "202608120001"},
        )
        for query_window in windows:
            with self.subTest(query_window=query_window), self.assertRaises(ValueError):
                fetch_bid_result_window_page(
                    service_base_url=BASE_URL, service_key="key", business_type="GOODS",
                    query_window=query_window, page_no=1, num_of_rows=999,
                    timeout_seconds=10,
                )


if __name__ == "__main__":
    unittest.main()
