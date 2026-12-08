import os
import unittest
from pathlib import Path
from unittest.mock import patch

import pendulum
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.bid_result import backfill_runtime
from mate_pipelines.nara.bid_result_sources import BidResultClientSettings

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))


def edge_signature(dag):
    return {
        (upstream, task.task_id)
        for task in dag.tasks
        for upstream in task.upstream_task_ids
    }


def task_setting(task, name):
    value = getattr(task, name, None)
    if value is not None:
        return value
    return getattr(task, "partial_kwargs", {}).get(name)


class BidResultBackfillRuntimeTests(unittest.TestCase):
    def test_manual_window_accepts_exact_one_day_and_is_deterministic(self):
        params = {
            "window_start": "2026-08-10T00:00:00+09:00",
            "window_end": "2026-08-11T00:00:00+09:00",
        }
        first = backfill_runtime.build_manual_backfill_plan(params, "manual__one")
        second = backfill_runtime.build_manual_backfill_plan(params, "manual__one")
        self.assertEqual(first, second)
        self.assertEqual(first["collectionMode"], "BACKFILL")
        self.assertEqual(
            first["queryWindow"],
            {"inqryBgnDt": "202608100000", "inqryEndDt": "202608110000"},
        )

    def test_manual_window_rejects_zero_reversed_over_one_day_and_bad_boundaries(self):
        cases = (
            ("2026-08-10T00:00:00+09:00", "2026-08-10T00:00:00+09:00"),
            ("2026-08-11T00:00:00+09:00", "2026-08-10T00:00:00+09:00"),
            ("2026-08-10T00:00:00+09:00", "2026-08-11T00:01:00+09:00"),
            ("2026-08-10T00:00:01+09:00", "2026-08-10T01:00:00+09:00"),
            ("2026-08-10T00:00:00", "2026-08-10T01:00:00+09:00"),
            (" 2026-08-10T00:00:00+09:00", "2026-08-10T01:00:00+09:00"),
        )
        for start, end in cases:
            with self.subTest(start=start, end=end), self.assertRaises(AirflowFailException):
                backfill_runtime.build_manual_backfill_plan(
                    {"window_start": start, "window_end": end}, "manual__one"
                )

    @patch(
        "mate_pipelines.bid_result.backfill_runtime.load_bid_result_client_settings",
        return_value=BidResultClientSettings("https://example.test", 999, 10),
    )
    def test_first_page_plans_cover_each_business_once_without_raw_payload(self, settings):
        plans = backfill_runtime.build_window_first_page_plans(
            {
                "collectionRunId": 101,
                "queryWindow": {"inqryBgnDt": "202608100000", "inqryEndDt": "202608110000"},
            }
        )
        self.assertEqual({plan["businessType"] for plan in plans}, {"CONSTRUCTION", "GOODS", "SERVICE"})
        self.assertEqual(len({plan["sourceOperation"] for plan in plans}), 3)
        self.assertTrue(all(plan["pageNo"] == 1 for plan in plans))
        self.assertTrue(all("payloadJson" not in plan for plan in plans))

    @patch("mate_pipelines.bid_result.backfill_runtime.airflow_max_map_length", return_value=10)
    def test_remaining_window_pages_cover_zero_boundary_and_multiple_pages(self, max_map):
        summaries = [
            {"businessType": "CONSTRUCTION", "sourceOperation": "A", "pageCount": 1},
            {"businessType": "GOODS", "sourceOperation": "B", "pageCount": 2},
            {"businessType": "SERVICE", "sourceOperation": "C", "pageCount": 3},
        ]
        pages = backfill_runtime.build_remaining_window_page_plans(summaries)
        self.assertEqual(
            [(page["businessType"], page["pageNo"]) for page in pages],
            [("GOODS", 2), ("SERVICE", 2), ("SERVICE", 3)],
        )

    @patch("mate_pipelines.bid_result.backfill_runtime.airflow_max_map_length", return_value=1)
    def test_remaining_window_pages_reject_incomplete_duplicate_and_map_overflow(self, max_map):
        incomplete = [{"businessType": "GOODS", "sourceOperation": "B", "pageCount": 1}]
        duplicate = [
            {"businessType": "GOODS", "sourceOperation": "B", "pageCount": 1},
            {"businessType": "GOODS", "sourceOperation": "B", "pageCount": 1},
            {"businessType": "SERVICE", "sourceOperation": "C", "pageCount": 1},
        ]
        overflow = [
            {"businessType": "CONSTRUCTION", "sourceOperation": "A", "pageCount": 2},
            {"businessType": "GOODS", "sourceOperation": "B", "pageCount": 2},
            {"businessType": "SERVICE", "sourceOperation": "C", "pageCount": 1},
        ]
        for summaries in (incomplete, duplicate, overflow):
            with self.subTest(summaries=summaries), self.assertRaises(AirflowFailException):
                backfill_runtime.build_remaining_window_page_plans(summaries)

    @patch("mate_pipelines.bid_result.backfill_runtime.airflow_max_map_length", return_value=10)
    def test_remaining_window_pages_reject_non_integer_page_counts(self, max_map):
        for invalid_count in (True, 1.5, "2", 0, -1):
            summaries = [
                {"businessType": "CONSTRUCTION", "sourceOperation": "A", "pageCount": invalid_count},
                {"businessType": "GOODS", "sourceOperation": "B", "pageCount": 1},
                {"businessType": "SERVICE", "sourceOperation": "C", "pageCount": 1},
            ]
            with self.subTest(page_count=invalid_count), self.assertRaises(AirflowFailException):
                backfill_runtime.build_remaining_window_page_plans(summaries)

    def test_window_request_key_is_stable_and_separates_business_operation_and_page(self):
        plan = {
            "collectionRunId": 101,
            "businessType": "GOODS",
            "sourceOperation": "GET_OPENG_RESULT_LIST_INFO_THNG",
            "queryWindow": {"inqryBgnDt": "202608100000", "inqryEndDt": "202608110000"},
        }
        key = backfill_runtime._window_request_key(plan, 1)
        self.assertEqual(key, backfill_runtime._window_request_key(plan, 1))
        self.assertNotEqual(key, backfill_runtime._window_request_key(plan, 2))
        self.assertNotEqual(
            key,
            backfill_runtime._window_request_key({**plan, "businessType": "SERVICE"}, 1),
        )


class BidResultDagShapeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bag = DagBag(dag_folder=str(DAG_FOLDER), include_examples=False)
        cls.sync = cls.bag.get_dag("mate-bid-result-sync")
        cls.backfill = cls.bag.get_dag("mate-bid-result-backfill")

    def test_dags_import_with_exact_schedule_and_trigger_contracts(self):
        self.assertEqual(self.bag.import_errors, {})
        self.assertIsNotNone(self.sync)
        self.assertIsNotNone(self.backfill)
        self.assertIn("*/5 * * * *", repr(self.sync.timetable))
        self.assertIsNone(self.backfill.schedule)
        for dag in (self.sync, self.backfill):
            self.assertFalse(dag.catchup)
            self.assertEqual(dag.max_active_runs, 1)
            self.assertEqual(dag.start_date, pendulum.datetime(2026, 1, 1, tz="Asia/Seoul"))

    def test_sync_default_limit_keeps_detail_targets_within_backend_cap(self):
        # 요약 1건당 상세 대상이 최대 5개 생기고 Backend는 한 Run에 100개까지만 받는다.
        # 기본값이 이 곱을 넘으면 상세 대상 확정이 409로 거절돼 수집이 멈춘다.
        max_detail_targets_per_summary = 5
        backend_max_detail_targets = 100
        limit = self.sync.params["limit"]
        self.assertLessEqual(
            limit * max_detail_targets_per_summary,
            backend_max_detail_targets,
            "개찰 결과 재확인 기본 limit은 20 이하여야 합니다.",
        )

    def test_core_dependency_order_cannot_bypass_readiness_or_finalization(self):
        sync_edges = edge_signature(self.sync)
        for edge in (
            ("build_recheck_plan", "create_recheck_run"),
            ("create_recheck_run", "prepare_summary_targets"),
            ("prepare_summary_targets", "sync_summary_target"),
            ("sync_summary_target", "wait_for_summary_readiness"),
            ("wait_for_summary_readiness", "create_detail_target_snapshot"),
            ("load_unresolved_detail_targets", "sync_detail_target"),
            ("sync_detail_target", "wait_for_final_readiness"),
            ("wait_for_final_readiness", "complete_bid_result_operation"),
            ("complete_bid_result_operation", "assert_bid_result_terminal_status"),
            ("choose_finalization_path", "fail_bid_result_operation"),
        ):
            self.assertIn(edge, sync_edges)

        backfill_edges = edge_signature(self.backfill)
        for edge in (
            ("build_window_first_page_plans", "sync_window_first_page"),
            ("sync_window_first_page", "build_window_remaining_page_plans"),
            ("build_window_remaining_page_plans", "sync_window_remaining_page"),
            ("sync_window_remaining_page", "wait_for_summary_readiness"),
        ):
            self.assertIn(edge, backfill_edges)

    def test_nara_tasks_share_pool_retry_timeout_and_xcom_contract(self):
        for dag, task_ids in (
            (self.sync, ("sync_summary_target", "sync_detail_target")),
            (self.backfill, ("sync_window_first_page", "sync_window_remaining_page", "sync_detail_target")),
        ):
            for task_id in task_ids:
                with self.subTest(dag=dag.dag_id, task_id=task_id):
                    task = dag.task_dict[task_id]
                    self.assertEqual(task_setting(task, "pool"), "nara_api")
                    self.assertEqual(task_setting(task, "retries"), 3)
                    self.assertTrue(task_setting(task, "retry_exponential_backoff"))
                    self.assertIsNotNone(task_setting(task, "execution_timeout"))
        for dag, task_id in (
            (self.sync, "sync_summary_target"),
            (self.sync, "sync_detail_target"),
            (self.backfill, "sync_window_remaining_page"),
            (self.backfill, "sync_detail_target"),
        ):
            self.assertFalse(task_setting(dag.task_dict[task_id], "do_xcom_push"))

    def test_readiness_sensors_reschedule_and_terminal_assertion_has_no_retry(self):
        for dag in (self.sync, self.backfill):
            for task_id in ("wait_for_summary_readiness", "wait_for_final_readiness"):
                task = dag.task_dict[task_id]
                self.assertEqual(task_setting(task, "mode"), "reschedule")
                self.assertEqual(task_setting(task, "trigger_rule").value, "all_done")
            self.assertEqual(task_setting(dag.task_dict["assert_bid_result_terminal_status"], "retries"), 0)


class BidResultRuntimeConfigTests(unittest.TestCase):
    def test_compose_and_env_example_expose_bid_result_defaults(self):
        compose = (PROJECT_ROOT / "docker-compose.yaml").read_text()
        env_example = (PROJECT_ROOT / ".env.example").read_text()
        expected = (
            "NARA_BID_RESULT_SERVICE_BASE_URL",
            "NARA_BID_RESULT_NUM_OF_ROWS",
            "NARA_BID_RESULT_HTTP_TIMEOUT_SECONDS",
        )
        for name in expected:
            self.assertIn(name, compose)
            self.assertIn(name, env_example)


if __name__ == "__main__":
    unittest.main()
