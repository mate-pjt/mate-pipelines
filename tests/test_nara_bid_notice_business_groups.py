import os
import unittest
from dataclasses import FrozenInstanceError
from pathlib import Path
from unittest.mock import Mock, patch

from airflow.dag_processing.dagbag import DagBag
from mate_pipelines.nara.bid_notice_sources import (
    BID_NOTICE_SOURCE_CONFIGS,
    CONSTRUCTION_BID_NOTICE_SOURCE,
    GOODS_BID_NOTICE_SOURCE,
    SERVICE_BID_NOTICE_SOURCE,
    BidNoticeBusinessType,
    get_bid_notice_source_config,
)
from mate_pipelines.nara.payloads import (
    BidNoticePayloadError,
    build_remaining_bid_notice_page_plans,
    collect_bid_notice_source_payload,
)


QUERY_WINDOW = {
    "collectionMode": "INCREMENTAL",
    "inqryBgnDt": "202608060000",
    "inqryEndDt": "202608060029",
}
SUCCESS_PAYLOAD = {
    "response": {
        "header": {"resultCode": "00"},
        "body": {"totalCount": 0, "items": []},
    }
}
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))


class BidNoticeSourceConfigTests(unittest.TestCase):
    def test_three_business_sources_have_exact_unique_contracts(self):
        expected = (
            (
                CONSTRUCTION_BID_NOTICE_SOURCE,
                BidNoticeBusinessType.CONSTRUCTION,
                "GET_BID_PBLANC_LIST_INFO_CNSTWK",
                "NARA_BID_NOTICE_CONSTRUCTION_LIST_URL",
                "getBidPblancListInfoCnstwk",
                "collect_construction_bid_notices",
            ),
            (
                GOODS_BID_NOTICE_SOURCE,
                BidNoticeBusinessType.GOODS,
                "GET_BID_PBLANC_LIST_INFO_THNG",
                "NARA_BID_NOTICE_GOODS_LIST_URL",
                "getBidPblancListInfoThng",
                "collect_goods_bid_notices",
            ),
            (
                SERVICE_BID_NOTICE_SOURCE,
                BidNoticeBusinessType.SERVICE,
                "GET_BID_PBLANC_LIST_INFO_SERVC",
                "NARA_BID_NOTICE_SERVICE_LIST_URL",
                "getBidPblancListInfoServc",
                "collect_service_bid_notices",
            ),
        )

        self.assertEqual(BID_NOTICE_SOURCE_CONFIGS, tuple(case[0] for case in expected))
        for config, business_type, operation, env_name, url_suffix, group_id in expected:
            with self.subTest(business_type=business_type):
                self.assertEqual(config.business_type, business_type)
                self.assertEqual(config.source_operation, operation)
                self.assertEqual(config.url_env_name, env_name)
                self.assertTrue(config.default_url.endswith(url_suffix))
                self.assertEqual(config.task_group_id, group_id)
                self.assertIs(get_bid_notice_source_config(business_type), config)
                self.assertIs(get_bid_notice_source_config(business_type.value), config)

        for field_name in ("business_type", "source_operation", "url_env_name", "default_url", "task_group_id"):
            values = [getattr(config, field_name) for config in BID_NOTICE_SOURCE_CONFIGS]
            self.assertEqual(len(values), len(set(values)), field_name)

    def test_source_config_is_immutable_and_rejects_unknown_business_types(self):
        with self.assertRaises(FrozenInstanceError):
            CONSTRUCTION_BID_NOTICE_SOURCE.source_operation = "changed"

        for invalid_value in (None, "", "construction", "OTHER", True):
            with self.subTest(invalid_value=invalid_value):
                with self.assertRaises((TypeError, ValueError)):
                    get_bid_notice_source_config(invalid_value)


class BidNoticeBusinessPayloadTests(unittest.TestCase):
    @patch("mate_pipelines.nara.payloads.pendulum.now")
    @patch("mate_pipelines.nara.payloads.fetch_bid_notice_list_page")
    def test_operations_produce_distinct_keys_without_business_type_in_body(
        self,
        fetch_page,
        pendulum_now,
    ):
        fetch_page.return_value = SUCCESS_PAYLOAD
        pendulum_now.return_value.to_iso8601_string.return_value = (
            "2026-08-06T00:30:00+09:00"
        )
        request_keys = []

        for config in BID_NOTICE_SOURCE_CONFIGS:
            with self.subTest(business_type=config.business_type):
                first = collect_bid_notice_source_payload(
                    nara_base_url=config.default_url,
                    service_key="secret-key",
                    query_window=QUERY_WINDOW,
                    page_no=1,
                    num_of_rows=100,
                    inqry_div="1",
                    timeout_seconds=10,
                    source_operation=config.source_operation,
                    collection_run_id=101,
                    collection_operation="BID_NOTICE_LIST",
                )
                repeated = collect_bid_notice_source_payload(
                    nara_base_url=config.default_url,
                    service_key="secret-key",
                    query_window=QUERY_WINDOW,
                    page_no=1,
                    num_of_rows=100,
                    inqry_div="1",
                    timeout_seconds=10,
                    source_operation=config.source_operation,
                    collection_run_id=101,
                    collection_operation="BID_NOTICE_LIST",
                )

                self.assertEqual(first["operation"], config.source_operation)
                self.assertEqual(first["requestKey"], repeated["requestKey"])
                self.assertIn(config.source_operation, first["requestKey"])
                self.assertNotIn("businessType", first)
                self.assertNotIn("businessType", first["requestParams"])
                self.assertNotIn("serviceKey", first["requestParams"])
                request_keys.append(first["requestKey"])

        self.assertEqual(len(request_keys), len(set(request_keys)))

    @patch("mate_pipelines.nara.payloads.fetch_bid_notice_list_page")
    def test_invalid_source_operation_fails_before_external_call(self, fetch_page):
        for source_operation in (None, "", "   ", True):
            with self.subTest(source_operation=source_operation):
                with self.assertRaises(BidNoticePayloadError):
                    collect_bid_notice_source_payload(
                        nara_base_url="https://nara.test",
                        service_key="secret-key",
                        query_window=QUERY_WINDOW,
                        page_no=1,
                        num_of_rows=100,
                        inqry_div="1",
                        timeout_seconds=10,
                        source_operation=source_operation,
                    )

        fetch_page.assert_not_called()

    def test_remaining_pages_preserve_business_scope_and_reject_malformed_scope(self):
        base_plan = {
            "queryWindow": QUERY_WINDOW,
            "businessType": "GOODS",
            "inqryDiv": "3",
            "pageNo": 1,
            "numOfRows": 100,
            "collectionRunId": 101,
            "collectionOperation": "BID_NOTICE_LIST",
        }
        pages = build_remaining_bid_notice_page_plans(
            base_plan,
            {"pageNo": 1, "totalCount": 201},
        )

        self.assertEqual([page["pageNo"] for page in pages], [2, 3])
        self.assertTrue(all(page["businessType"] == "GOODS" for page in pages))
        self.assertTrue(all(page["inqryDiv"] == "3" for page in pages))
        legacy_pages = build_remaining_bid_notice_page_plans(
            {key: value for key, value in base_plan.items() if key != "businessType"},
            {"pageNo": 1, "totalCount": 101},
        )
        self.assertNotIn("businessType", legacy_pages[0])

        for invalid_value in ("", True, 1, 1.5, []):
            with self.subTest(invalid_value=invalid_value):
                with self.assertRaises(BidNoticePayloadError):
                    build_remaining_bid_notice_page_plans(
                        {**base_plan, "businessType": invalid_value},
                        {"pageNo": 1, "totalCount": 101},
                    )


class BidNoticeBackfillCompatibilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(DAG_FOLDER / "nara_bid_backfill_sync.py"),
            include_examples=False,
        )
        cls.dag = cls.dagbag.get_dag("nara_bid_backfill_sync")

    def test_backfill_imports_and_keeps_explicit_construction_source(self):
        self.assertEqual(self.dagbag.import_errors, {})
        task_callable = self.dag.task_dict["collect_bid_notice_page"].python_callable
        collect_payload = Mock(return_value={"requestKey": "stable"})
        query_window = {
            "collectionMode": "BACKFILL",
            "inqryBgnDt": "202608060000",
            "inqryEndDt": "202608062359",
        }
        get_env = Mock(return_value="https://nara.test/construction")

        with patch.dict(
            task_callable.__globals__,
            {
                "get_current_context": Mock(
                    return_value={"params": {"page_no": 1, "inqry_div": "1"}}
                ),
                "get_env": get_env,
                "get_required_env": Mock(return_value="secret-key"),
                "get_env_int": Mock(side_effect=lambda _name, default: default),
                "collect_bid_notice_source_payload": collect_payload,
            },
        ):
            result = task_callable(query_window)

        self.assertEqual(result, {"requestKey": "stable"})
        self.assertEqual(
            get_env.call_args.args[0],
            "NARA_BID_NOTICE_CONSTRUCTION_LIST_URL",
        )
        self.assertEqual(
            collect_payload.call_args.kwargs["source_operation"],
            "GET_BID_PBLANC_LIST_INFO_CNSTWK",
        )


if __name__ == "__main__":
    unittest.main()
