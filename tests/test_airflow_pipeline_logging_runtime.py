"""LocalExecutor spawn/SDK task runner를 지난 닫힌 저장 JSON을 검산한다.

실제 pinned verification image에서 unittest discovery로 실행할 수 있다.
필수 의존성이나 spawn 실행 실패는 skip하지 않는다. 실행 증거는 출력한
임시 디렉터리에 보존하며 process는 이 suite의 세션만 정리한다.
"""

import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/airflow_pipeline_logging_runtime_dag.py"
SCENARIOS = "success,pending,blocked,permanent,lost,exhausted,malformed"


def _run_owned(command, environment, output, timeout):
    """이 검사에서 시작한 session만 timeout 시 회수하고 원본 출력을 보존한다."""
    with output.open("w") as stream:
        process = subprocess.Popen(command, env=environment, cwd=ROOT,  # noqa: S603 - 고정 인자만 쓰는 호출
            stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            code = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=10)
            raise AssertionError(f"Owned runtime timed out; evidence: {output}") from None
    if code:
        raise AssertionError(f"Runtime exited {code}; evidence: {output}\n" + output.read_text()[-14000:])


class AirflowPipelineStoredLoggingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.evidence = Path(tempfile.mkdtemp(prefix="mat275-stored-", dir=os.environ.get("MAT275_EVIDENCE_DIR")))
        home = cls.evidence / "airflow"
        dags = cls.evidence / "dags"
        dags.mkdir()
        shutil.copyfile(FIXTURE, dags / FIXTURE.name)
        environment = {**os.environ,
            "AIRFLOW_HOME": str(home),
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{home}/airflow.db",
            "AIRFLOW__CORE__DAGS_FOLDER": str(dags),
            "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps([{
                "name": "dags-folder", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(dags)},
            }]),
            "AIRFLOW__CORE__EXECUTOR": "LocalExecutor", "AIRFLOW__CORE__PARALLELISM": "2",
            "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
            "AIRFLOW__LOGGING__LOGGING_CONFIG_CLASS": "log_config.LOGGING_CONFIG",
            "AIRFLOW__API_AUTH__JWT_SECRET": "mat275-synthetic-execution-signing-key-" * 2,
            "MATE_AIRFLOW_LOCAL_EXECUTOR_START_METHOD": "spawn",
            "MATE_BACKEND_BASE_URL": "http://backend.test",
            "MATE_BACKEND_INGESTION_TOKEN": "mat275-private-auth",
            "MATE_BACKEND_HTTP_TIMEOUT_SECONDS": "10",
            "MAT275_RUNTIME_SCENARIOS": SCENARIOS,
            "PYTHONPATH": os.pathsep.join((str(ROOT), str(ROOT / "components"), str(ROOT / "config"))),
        }
        print(f"MAT275_EVIDENCE {cls.evidence}", flush=True)
        _run_owned([sys.executable, "-m", "airflow", "db", "migrate"], environment,
                   cls.evidence / "migration.log", 120)
        _run_owned([sys.executable, "-m", "tests.fixtures.airflow_pipeline_logging_runtime_support",
                    str(cls.evidence)], environment, cls.evidence / "runtime.log", 1800)
        cls.runs = json.loads((cls.evidence / "results.json").read_text())
        if len(cls.runs) != 9:
            raise AssertionError("Missing required runtime scenarios")

    def rows(self, run, task, attempt=1):
        path = f"task_id={task}/attempt={attempt}.log"
        self.assertIn(path, run["files"])
        lines = run["files"][path].splitlines()
        self.assertTrue(lines, path)
        return [json.loads(line) for line in lines if line.strip()]

    def events(self, run, task, attempt=1, code=None):
        rows = [row for row in self.rows(run, task, attempt)
                if row.get("logger", "").startswith("mate.pipeline.")]
        if code:
            rows = [row for row in rows if f"eventCode={code}" in row["event"]]
        return rows

    def calls(self, run, task, attempt=1):
        path = self.evidence / "calls" / run["run_id"] / task / f"{attempt}.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()]

    def scenario(self, name):
        return next(run for run in self.runs if run["scenario"] == name)

    def test_partial_full_task_dag_xcom_and_stored_severity(self):
        for run in [r for r in self.runs if r["scenario"] == "success"]:
            self.assertEqual(run["state"], "success")
            for task, run_id, outcome, count, level in (
                ("partial", 12, "PARTIAL", 18, "warning"), ("full", 13, "FULL", 0, "info"),
            ):
                run_id += run["sync_id_offset"]
                with self.subTest(run=run["run_id"], task=task):
                    self.assertEqual(run["tasks"][task], {"state": "success", "try_number": 1})
                    result = run["xcoms"][task]
                    self.assertEqual(result["syncRunId"], run_id)
                    self.assertEqual(len(result), 10)
                    self.assertEqual(result["completionOutcome"], outcome)
                    self.assertEqual(result["runStatus"], "PARTIALLY_APPLIED" if count else "APPLIED")
                    self.assertEqual(
                        result["relationPublicationStatus"], "PARTIALLY_COMMITTED" if count else "COMMITTED"
                    )
                    self.assertEqual(result["finalDeferredRelationItemCount"], count)
                    terminal = self.events(run, task, code="INDUSTRY_SYNC_COMPLETED")
                    self.assertEqual(len(terminal), 1)
                    self.assertEqual(terminal[0]["level"], level)
                    self.assertEqual(terminal[0]["event"],
                        f"industry_sync_{outcome.lower()} | eventCode=INDUSTRY_SYNC_COMPLETED "
                        f"operation=getIndstrytyBaseLawrgltInfoList requestKey=industry-sync:{run_id} "
                        f"status={outcome} finalDeferredRelationItemCount={count}")
                    self.assertEqual(len(self.events(run, task)), 2)

    def test_pending_blocked_permanent_and_malformed_have_no_false_completion(self):
        for name in ("pending", "blocked", "permanent", "malformed"):
            run = self.scenario(name)
            with self.subTest(scenario=name):
                self.assertEqual(run["state"], "failed")
                self.assertEqual(run["tasks"]["complete"]["state"], "failed")
                self.assertNotIn("complete", run["xcoms"])
                for content in run["files"].values():
                    self.assertNotIn("eventCode=INDUSTRY_SYNC_COMPLETED", content)
                events = self.events(run, "complete")
                if name == "pending":
                    self.assertTrue(events)
                    self.assertTrue(all("eventCode=PROCESSING_READINESS_CHECKED" in row["event"] for row in events))
                else:
                    self.assertEqual(len(events), 1)
                    self.assertEqual(events[0]["level"], "error")
                    self.assertIn("willRetry=false attempt=1 maxAttempts=2", events[0]["event"])

    def test_lost_response_and_retry_exhaustion_store_distinct_attempts(self):
        for name in ("lost", "exhausted"):
            run = self.scenario(name)
            with self.subTest(scenario=name):
                self.assertEqual(run["tasks"]["complete"]["try_number"], 2)
                first = self.events(run, "complete", 1)
                self.assertEqual(len(first), 1)
                self.assertEqual(first[0]["level"], "warning")
                self.assertIn("eventCode=REMOTE_REQUEST_FAILED", first[0]["event"])
                self.assertIn("retryable=true willRetry=true attempt=1 maxAttempts=2", first[0]["event"])
                second = self.events(run, "complete", 2)
                for attempt in (1, 2):
                    requests = [row for row in self.calls(run, "complete", attempt) if row["kind"] == "request"]
                    self.assertEqual(len(requests), 1)
                    self.assertEqual(requests[0]["body"], {"expectedRunRevision": 7})
                if name == "lost":
                    self.assertEqual(run["state"], "success")
                    self.assertEqual(run["tasks"]["complete"]["state"], "success")
                    self.assertEqual(run["xcoms"]["complete"]["completionOutcome"], "PARTIAL")
                    self.assertEqual(run["xcoms"]["complete"]["finalDeferredRelationItemCount"], 18)
                    self.assertEqual(len(second), 2)
                    terminal = self.events(run, "complete", 2, "INDUSTRY_SYNC_COMPLETED")
                    self.assertEqual(len(terminal), 1)
                    self.assertEqual(terminal[0]["level"], "warning")
                    self.assertIn("status=PARTIAL finalDeferredRelationItemCount=18", terminal[0]["event"])
                else:
                    self.assertEqual(run["state"], "failed")
                    self.assertEqual(run["tasks"]["complete"]["state"], "failed")
                    self.assertNotIn("complete", run["xcoms"])
                    self.assertEqual(len(second), 1)
                    self.assertEqual(second[0]["level"], "error")
                    self.assertIn("eventCode=REMOTE_REQUEST_FAILED", second[0]["event"])
                    self.assertIn("retryable=true willRetry=false attempt=2 maxAttempts=2", second[0]["event"])

    def test_real_spawn_worker_child_config_and_file_isolation(self):
        seen_ids = set()
        for run in self.runs:
            self.assertNotIn(run["run_id"], seen_ids)
            seen_ids.add(run["run_id"])
            self.assertTrue(run["worker_pids"])
            for task, state in run["tasks"].items():
                for attempt in range(1, state["try_number"] + 1):
                    with self.subTest(run=run["run_id"], task=task, attempt=attempt):
                        calls = self.calls(run, task, attempt)
                        process = next(row for row in calls if row["kind"] == "process")
                        self.assertIn(process["ppid"], run["worker_pids"])
                        self.assertNotEqual(process["pid"], process["ppid"])
                        self.assertEqual(process["start_method"], "spawn")
                        self.assertEqual(process["config"], "log_config.LOGGING_CONFIG")
                        self.assertEqual(process["mate_handlers"], [])
                        self.assertTrue(process["mate_propagate"])
                        self.assertEqual((process["dag_id"], process["run_id"], process["task_id"]),
                                         (run["dag_id"], run["run_id"], task))
                        events = self.events(run, task, attempt)
                        requests = [row for row in calls if row["kind"] == "request"]
                        if task != "safe_fields":
                            completed = int(run["scenario"] == "success" or
                                            run["scenario"] == "lost" and attempt == 2)
                            self.assertEqual(len(events), len(requests) + completed)
                        for row in events:
                            self.assertEqual(row["event"].count("eventCode="), 1)
                            keys = re.findall(r"(?:^| )(\w+)=", row["event"])
                            self.assertEqual(len(keys), len(set(keys)))
                            if task == "partial":
                                self.assertIn(f"requestKey=industry-sync:{12 + run['sync_id_offset']} ", row["event"])
                            if task == "full":
                                self.assertIn(f"requestKey=industry-sync:{13 + run['sync_id_offset']} ", row["event"])
                            for other in self.runs:
                                if other["run_id"] != run["run_id"]:
                                    self.assertNotIn(other["run_id"], row["event"])
        for run in [r for r in self.runs if r["scenario"] == "success"]:
            # 동일 DAG의 독립 task들이 실제 두 spawn worker를 사용했다.
            self.assertEqual(len(run["worker_pids"]), 2)
        concurrent = [r for r in self.runs if r["scenario"] == "success"][1:]
        self.assertEqual(len(concurrent), 2)
        self.assertTrue(any(max(a[0], b[0]) < min(a[1], b[1])
            for a in concurrent[0]["intervals"].values()
            for b in concurrent[1]["intervals"].values()), "No actual overlap between the two runs")

    def test_private_markers_escape_zero_false_survive_closed_file(self):
        from tests.fixtures.airflow_pipeline_logging_runtime_support import PRIVATE_MARKERS

        for run in self.runs:
            for path, content in run["files"].items():
                with self.subTest(run=run["run_id"], path=path):
                    for marker in PRIVATE_MARKERS:
                        self.assertNotIn(marker, content)
                    for line in content.splitlines():
                        row = json.loads(line)
                        if row.get("logger", "").startswith("mate.pipeline."):
                            self.assertNotIn("\r", row["event"])
                            self.assertNotIn("\n", row["event"])
            if run["scenario"] == "success":
                rows = self.events(run, "safe_fields")
                self.assertEqual(len(rows), 1)
                expected_key = f"safe:{run['run_id']}:safe_fields"
                self.assertEqual(run["xcoms"]["safe_fields"], {"requestKey": expected_key})
                self.assertEqual(rows[0]["event"],
                    "safe\\r\\nFORGED_EVENT | eventCode=SOURCE_PAGE_COLLECTED "
                    f"requestKey={expected_key} status=safe\\r\\nFORGED_STATUS "
                    "itemCount=0 retryable=false willRetry=false attempt=0 maxAttempts=0")


if __name__ == "__main__":
    unittest.main()
