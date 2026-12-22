import os
import unittest
from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))

EXPECTED_POOLED_TASKS = {
    "mate-base-amount-window": {
        *{
            f"{business_type}.sync_{page_kind}_base_amount_page"
            for business_type in ("construction", "goods", "service")
            for page_kind in ("first", "remaining")
        },
    },
    "mate-base-amount-manual": {
        "process_manual_request.collect_and_post_source",
    },
    "mate-base-amount-recheck": {
        "sync_recheck_target",
    },
    "mate-bid-result-sync": {
        "sync_summary_target",
        "sync_detail_target",
    },
    "mate-bid-result-backfill": {
        "sync_window_first_page",
        "sync_window_remaining_page",
        "sync_detail_target",
    },
    "nara_bid_backfill_sync": {
        "collect_bid_notice_page",
        "execute_bound_attempt",
    },
    # 복구 DAG는 나라장터를 직접 호출하지 않고 증분 DAG 실행만 만든다.
    "nara_bid_notice_enrichment_recovery": set(),
    "nara_bid_notice_enrichment_sync": {
        *{
            f"collect_{business_type}_bid_notices.sync_{query_type}_{page_kind}_page"
            for business_type in ("construction", "goods", "service")
            for query_type in ("registered", "changed")
            for page_kind in ("first", "remaining")
        },
        "sync_first_license_limit_page",
        "sync_remaining_license_limit_page",
        "sync_first_participation_region_page",
        "sync_remaining_participation_region_page",
        "collect_goods_purchase_items.sync_first_window_page",
        "collect_goods_purchase_items.sync_remaining_window_page",
        "collect_service_purchase_items.sync_first_window_page",
        "collect_service_purchase_items.sync_remaining_window_page",
        "sync_unresolved_purchase_item_target_batch",
    },
    "nara_bid_notice_purchase_item_manual": {
        "collect_and_post_direct_pages",
    },
    "nara_bid_notice_license_limit_target_sync": {
        "collect_first_license_limit_source_payload",
        "collect_remaining_license_limit_source_payload",
    },
    "nara_industry_master_sync": {
        "collect_first_industry_master_page",
        "collect_remaining_industry_master_page",
    },
}


class NaraApiPoolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(DAG_FOLDER),
            include_examples=False,
        )

    def test_all_nara_http_tasks_share_the_same_pool(self):
        self.assertEqual(self.dagbag.import_errors, {})
        nara_dag_ids = {
            dag_id
            for dag_id, dag in self.dagbag.dags.items()
            if "nara" in dag.tags
        }
        self.assertEqual(nara_dag_ids, set(EXPECTED_POOLED_TASKS))

        for dag_id, expected_task_ids in EXPECTED_POOLED_TASKS.items():
            with self.subTest(dag_id=dag_id):
                dag = self.dagbag.get_dag(dag_id)
                self.assertIsNotNone(dag)

                pooled_task_ids = {
                    task_id
                    for task_id, task in dag.task_dict.items()
                    if getattr(task, "pool", None) == "nara_api"
                    or getattr(task, "partial_kwargs", {}).get("pool") == "nara_api"
                }
                self.assertEqual(pooled_task_ids, expected_task_ids)

    def test_replaced_dag_ids_are_not_loaded(self):
        self.assertNotIn("nara_bid_incremental_sync", self.dagbag.dags)
        self.assertNotIn("nara_bid_notice_license_limit_sync", self.dagbag.dags)
        self.assertIn("nara_bid_notice_license_limit_target_sync", self.dagbag.dags)
        self.assertFalse((DAG_FOLDER / "nara_bid_incremental_sync.py").exists())
        self.assertFalse(
            (DAG_FOLDER / "nara_bid_notice_license_limit_sync.py").exists()
        )


if __name__ == "__main__":
    unittest.main()
