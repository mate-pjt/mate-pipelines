"""실제 Airflow in-process task runner/API/DB 회귀 검증; scheduler 배포 E2E는 아니다.

DAG.test는 실제 provider 분기, task_runner.run/finalize, Execution API 및 DB를
사용한다. 외부 HTTP/worker spawn은 검사하지 않으며 분기 결과나 성공 상태를
mock/주입하지 않는다. 테스트 전용 DAG만 실행하고 그 Run만 clear한다.
"""

import json
import os
from pathlib import Path
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

import pendulum
from sqlalchemy import select

from airflow import settings
from airflow.dag_processing.dagbag import DagBag
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance, clear_task_instances
from airflow.models.xcom import XComModel
from airflow.sdk.definitions.dag import _run_task
from airflow.serialization.serialized_objects import DagSerialization


class BranchFinalizationRuntimeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture_dir = Path(__file__).resolve().parent / "fixtures"
        # LocalDagBundle의 path 기본값은 초기 settings.DAGS_FOLDER 캐시다.
        # core 설정만 바꾸면 깨끗한 CI에서 fixture를 찾지 못하므로 공식 bundle
        # 설정에 경로를 명시한다. 환경 우선순위도 처리하고 class 종료 시 원복한다.
        bundle_config = json.dumps([{
            "name": "mat222-runtime-fixture",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(cls.fixture_dir)},
        }])
        bundle_environment = patch.dict(os.environ, {
            "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": bundle_config,
            "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
        })
        bundle_environment.start()
        cls.addClassCleanup(bundle_environment.stop)
        bag = DagBag(dag_folder=str(cls.fixture_dir / "branch_finalization_runtime_dag.py"),
                     include_examples=False)
        if bag.import_errors:
            raise AssertionError(bag.import_errors)
        cls.dag = bag.dags["mat222_branch_finalization_runtime"]

    def run_scenario(self, scenario, logical_date=None):
        # 무작위 microsecond를 사용해 같은 DB의 기존 fixture Run을 건드리지 않는다.
        logical_date = logical_date or pendulum.now("UTC").add(microseconds=int(uuid4().hex[:5], 16))
        run = self.dag.test(logical_date=logical_date, run_conf={"scenario": scenario})
        return self.snapshot(run, logical_date)

    def snapshot(self, run, logical_date):
        with settings.Session() as session:
            states = {(ti.task_id, ti.map_index): (ti.state, ti.try_number)
                      for ti in session.scalars(select(TaskInstance).where(
                          TaskInstance.dag_id == self.dag.dag_id, TaskInstance.run_id == run.run_id))}
            values = {(row.task_id, row.key, row.map_index): json.loads(row.value)
                      if isinstance(row.value, str) else row.value
                      for row in session.scalars(select(XComModel).where(
                          XComModel.dag_id == self.dag.dag_id, XComModel.run_id == run.run_id))}
        return run, states, values, logical_date

    def resume_cleared_fixture(self, original):
        """같은 fixture Run을 공식 clear 후 실제 task runner로 재개한다.

        DAG.test는 동일 날짜의 Run을 삭제/재생성하므로 재사용하지 않는다.
        아래는 DAG.test의 준비/의존성 루프다. 성공 상태는 runner 결과로만 저장된다.
        """
        scheduler_dag = DagSerialization.deserialize_dag(DagSerialization.serialize_dag(self.dag))
        with settings.Session() as session:
            run = session.scalar(select(DagRun).where(
                DagRun.dag_id == self.dag.dag_id, DagRun.run_id == original[0].run_id))
            self.assertIsNotNone(run)
            run.dag = scheduler_dag
            clear_task_instances(run.get_task_instances(session=session), session=session,
                                 dag_run_state="running")
            session.commit()
            deadline = time.monotonic() + 300
            while run.state == "running":
                if time.monotonic() > deadline:
                    self.fail("isolated fixture resume exceeded 300 seconds")
                session.expire_all()
                ready, _ = run.update_state(session=session)
                for ti in ready:
                    ti.try_number += 1
                    ti.state = "scheduled"
                    ti.scheduled_dttm = pendulum.now("UTC")
                session.commit()
                scheduled = [ti for ti in run.get_task_instances(session=session) if ti.state == "scheduled"]
                for ti in scheduled:
                    _run_task(ti=ti, task=self.dag.task_dict[ti.task_id], run_triggerer=True)
                if not scheduled and run.state == "running":
                    time.sleep(0.1)
            session.commit()
            # Snapshot 식별자만 보존하며 metadata task/증거를 직접 고치지 않는다.
            return self.snapshot(run, original[3])

    def assert_observed(self, result, expected_status, expected_dag_state):
        run, states, values, _ = result
        self.assertEqual(str(run.state), expected_dag_state)
        observed = values[("observe_bid_notice_list_operation", "return_value", -1)]
        self.assertEqual(observed["status"], expected_status, observed)
        self.assertEqual(states[("assert_result", -1)][0], expected_dag_state)
        return states, values

    def assert_branch(self, values, selected):
        self.assertNotIn(("choose", "return_value", -1), values)
        evidence = values[("choose", "skipmixin_key", -1)]
        self.assertEqual(set(evidence["followed"]) & {"plans", "skip"}, {selected})
        # 실제 provider가 common descendant를 followed에 포함하는 형식을 검증한다.
        self.assertIn("observe_bid_notice_list_operation", evidence["followed"])

    def test_collect_real_branch_without_return_value_and_mapped_pages(self):
        states, values = self.assert_observed(self.run_scenario("collect"), "SUCCESS", "success")
        self.assert_branch(values, "plans")
        self.assertEqual(states[("pages", 0)][0], "success")
        self.assertEqual(states[("pages", 1)][0], "success")
        self.assertEqual(states[("skip", -1)][0], "skipped")

    def test_empty_real_branch_and_unexpanded_mapping_skip(self):
        states, values = self.assert_observed(self.run_scenario("empty"), "SUCCESS", "success")
        self.assert_branch(values, "skip")
        self.assertEqual(states[("plans", -1)][0], "skipped")
        self.assertEqual(states[("pages", -1)][0], "skipped")

    def test_one_actual_mapped_page_failure_remains_failed(self):
        states, values = self.assert_observed(self.run_scenario("failed_page"), "FAILED", "failed")
        self.assert_branch(values, "plans")
        self.assertEqual(states[("pages", 0)][0], "success")
        self.assertEqual(states[("pages", 1)][0], "failed")

    def test_nonterminal_backend_result_is_not_promoted_to_success(self):
        self.assert_observed(self.run_scenario("pending_backend"), "UNCONFIRMED", "failed")

    def test_real_branch_retry_publishes_current_evidence(self):
        states, values = self.assert_observed(self.run_scenario("retry"), "SUCCESS", "success")
        self.assertGreaterEqual(states[("choose", -1)][1], 2)
        self.assert_branch(values, "plans")

    def test_same_fixture_run_clear_does_not_reuse_old_branch_selection(self):
        first = self.run_scenario("switch_after_clear")
        _, old_values = self.assert_observed(first, "SUCCESS", "success")
        self.assert_branch(old_values, "plans")
        second = self.resume_cleared_fixture(first)
        self.assertEqual(second[0].run_id, first[0].run_id)
        states, values = self.assert_observed(second, "SUCCESS", "success")
        self.assertGreaterEqual(states[("choose", -1)][1], 2)
        self.assert_branch(values, "skip")
        # 실제 clear가 이전 expansion을 보존해도 새 skip 경로로 정상 판정한다.
        # 페이지의 try 번호가 늘지 않았으므로 이전 수집 task를 재실행한 성공이 아니다.
        for index in (0, 1):
            self.assertEqual(states[("pages", index)][0], "skipped")
            self.assertEqual(states[("pages", index)][1], first[1][("pages", index)][1])

    def test_distinct_runs_keep_opposite_branch_evidence_separate(self):
        first = self.run_scenario("empty")
        second = self.run_scenario("collect")
        self.assertNotEqual(first[0].run_id, second[0].run_id)
        _, left = self.assert_observed(first, "SUCCESS", "success")
        _, right = self.assert_observed(second, "SUCCESS", "success")
        self.assert_branch(left, "skip")
        self.assert_branch(right, "plans")
