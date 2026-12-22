import os
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pendulum
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.execution_time.comms import GetPreviousDagRun, PreviousDagRunResult
from mate_pipelines.bid_notice_enrichment import recovery
from mate_pipelines.bid_notice_enrichment.recovery import RecoveryWindow, find_recovery_targets

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))
ANCHOR = pendulum.datetime(2026, 12, 20, 8, 17, tz="UTC")


def scheduled(logical_date, run_type="scheduled"):
    return SimpleNamespace(run_type=run_type, logical_date=logical_date)


def previous_failed_run_from(runs):
    """메타 DB의 '이 시각보다 앞선 가장 최근 실패 실행' 조회를 흉내 낸다."""

    def previous_failed_run(before):
        earlier = [run for run in runs if run.logical_date < before]
        return max(earlier, key=lambda run: run.logical_date) if earlier else None

    return previous_failed_run


class RecoveryWindowTests(unittest.TestCase):
    def test_window_starts_one_minute_early_so_detail_request_keys_differ_from_failed_run(self):
        # 2026-12-14 18:00 KST 정기 실행은 17:30:00~17:59:59 구간을 맡는다. 복구는 시작을 1분 당겨 요청한다.
        window = RecoveryWindow.from_logical_date(pendulum.datetime(2026, 12, 14, 9, 0, tz="UTC"))

        self.assertEqual(
            window.trigger_kwargs(),
            {
                "trigger_run_id": "recover__20261214T1730",
                "conf": {
                    "window_start": "2026-12-14T17:29:00+09:00",
                    "window_end": "2026-12-14T17:59:59+09:00",
                    "collection_mode": "BACKFILL",
                    "bid_notice_num_of_rows": "100",
                },
            },
        )
        self.assertEqual(
            window.claimed_run_ids,
            ["recover__20261214T1730", "gap_20261214T1730", "gap_20261214T1730_m1"],
        )

    def test_window_constants_follow_incremental_dag_defaults(self):
        bag = DagBag(dag_folder=str(DAG_FOLDER / "nara_bid_notice_enrichment_sync.py"), include_examples=False)
        sync_dag = bag.get_dag(recovery.SYNC_DAG_ID)

        self.assertEqual(sync_dag.params["window_minutes"], recovery.INCREMENTAL_WINDOW_MINUTES)
        self.assertEqual(sync_dag.params["overlap_minutes"], recovery.INCREMENTAL_OVERLAP_MINUTES)
        self.assertIn("*/30 * * * *", repr(sync_dag.timetable))


class FindRecoveryTargetsTests(unittest.TestCase):
    def select(self, runs, claimed=(), **kwargs):
        counted = []

        def count_runs(run_ids):
            counted.append(run_ids)
            return sum(run_id in claimed for run_id in run_ids)

        targets = find_recovery_targets(
            anchor=ANCHOR,
            previous_failed_run=previous_failed_run_from(runs),
            count_runs=count_runs,
            **kwargs,
        )
        return [target["trigger_run_id"] for target in targets], counted

    def test_selects_only_scheduled_failed_runs_oldest_first(self):
        runs = [
            scheduled(pendulum.datetime(2026, 12, 17, 4, 0, tz="UTC")),
            scheduled(pendulum.datetime(2026, 12, 15, 5, 0, tz="UTC")),
            scheduled(pendulum.datetime(2026, 12, 16, 1, 0, tz="UTC"), run_type="manual"),
        ]

        run_ids, _ = self.select(runs)

        self.assertEqual(run_ids, ["recover__20261215T1330", "recover__20261217T1230"])

    def test_excludes_windows_older_than_lookback(self):
        runs = [
            scheduled(pendulum.datetime(2026, 12, 13, 8, 30, tz="UTC")),
            scheduled(pendulum.datetime(2026, 12, 13, 8, 0, tz="UTC")),
        ]

        run_ids, counted = self.select(runs)

        self.assertEqual(run_ids, ["recover__20261213T1700"])
        self.assertEqual(len(counted), 1)

    def test_skips_windows_already_recovered_or_repaired_by_hand(self):
        runs = [
            scheduled(pendulum.datetime(2026, 12, 14, 9, 0, tz="UTC")),
            scheduled(pendulum.datetime(2026, 12, 15, 5, 0, tz="UTC")),
            scheduled(pendulum.datetime(2026, 12, 15, 6, 30, tz="UTC")),
            scheduled(pendulum.datetime(2026, 12, 17, 2, 30, tz="UTC")),
        ]
        claimed = {"gap_20261214T1730", "recover__20261215T1330", "gap_20261215T1500_m1"}

        run_ids, _ = self.select(runs, claimed=claimed)

        self.assertEqual(run_ids, ["recover__20261217T1100"])

    def test_limits_triggers_per_run_and_stops_checking_after_limit(self):
        runs = [scheduled(pendulum.datetime(2026, 12, 17, hour, 0, tz="UTC")) for hour in range(5)]

        run_ids, counted = self.select(runs)

        self.assertEqual(run_ids, ["recover__20261217T0830", "recover__20261217T0930"])
        self.assertEqual(len(counted), 2)

    def test_returns_empty_list_without_failed_runs(self):
        run_ids, counted = self.select([])

        self.assertEqual(run_ids, [])
        self.assertEqual(counted, [])


class PreviousFailedSyncRunTests(unittest.TestCase):
    def test_reads_previous_failed_run_of_incremental_dag_through_supervisor(self):
        dag_run = SimpleNamespace(run_id="scheduled__2026-12-17T04:00:00+00:00")
        comms = Mock()
        comms.send.return_value = PreviousDagRunResult.model_construct(dag_run=dag_run)

        with patch("airflow.sdk.execution_time.task_runner.SUPERVISOR_COMMS", comms, create=True):
            result = recovery._previous_failed_sync_run(ANCHOR)

        self.assertIs(result, dag_run)
        self.assertEqual(
            comms.send.call_args.args[0],
            GetPreviousDagRun(dag_id="nara_bid_notice_enrichment_sync", logical_date=ANCHOR, state="failed"),
        )


class RecoveryDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(DAG_FOLDER / "nara_bid_notice_enrichment_recovery.py"),
            include_examples=False,
        )
        cls.dag = cls.dagbag.get_dag("nara_bid_notice_enrichment_recovery")

    def test_dag_imports_with_hourly_single_run_schedule(self):
        self.assertEqual(self.dagbag.import_errors, {})
        self.assertIsNotNone(self.dag)
        self.assertIn("17 * * * *", repr(self.dag.timetable))
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)

    def test_trigger_task_creates_incremental_runs_without_logical_date(self):
        trigger = self.dag.task_dict["trigger_window_recovery"]

        self.assertEqual(trigger.upstream_task_ids, {"select_failed_windows"})
        self.assertEqual(trigger.partial_kwargs["trigger_dag_id"], "nara_bid_notice_enrichment_sync")
        self.assertIsNone(trigger.partial_kwargs["logical_date"])
        self.assertTrue(trigger.partial_kwargs["skip_when_already_exists"])

    def test_select_task_counts_runs_of_incremental_dag_from_run_after(self):
        task_instance = Mock()
        task_instance.get_dr_count.return_value = 0
        context = {"task_instance": task_instance, "dag_run": SimpleNamespace(run_after=ANCHOR)}
        failed = scheduled(pendulum.datetime(2026, 12, 17, 4, 0, tz="UTC"))
        select = self.dag.task_dict["select_failed_windows"].python_callable

        with (
            patch.object(recovery, "get_current_context", return_value=context),
            patch.object(recovery, "_previous_failed_sync_run", side_effect=previous_failed_run_from([failed])),
        ):
            targets = select()

        self.assertEqual([target["trigger_run_id"] for target in targets], ["recover__20261217T1230"])
        task_instance.get_dr_count.assert_called_once_with(
            dag_id="nara_bid_notice_enrichment_sync",
            run_ids=["recover__20261217T1230", "gap_20261217T1230", "gap_20261217T1230_m1"],
        )


if __name__ == "__main__":
    unittest.main()
