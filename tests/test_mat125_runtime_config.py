import json
import multiprocessing
import os
import signal
import subprocess
import sys
import tempfile
import time
import types
import unittest
import uuid
from contextlib import suppress
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
START_METHOD_ENV = "MATE_AIRFLOW_LOCAL_EXECUTOR_START_METHOD"
REMOVED_CORE_ENV = "AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER"
STALE_PARENT_MODULE = "mat125_stale_scheduler_parent"
CLEAN_WORKER_MODULE = "mat125_clean_spawned_worker"
WORKER_RESULT_ENV = "MAT125_WORKER_RESULT_PATH"
TASK_RESULT_ENV = "MAT125_TASK_RESULT_PATH"
PROCESS_TIMEOUT_SECONDS = 20


def _supervised_task_probe() -> None:
    """실제 supervisor inner fork가 clean worker state만 상속했는지 기록한다."""
    from airflow.executors.local_executor import LocalExecutor

    result = {
        "has_parent_stale_module": STALE_PARENT_MODULE in sys.modules,
        "has_clean_worker_module": CLEAN_WORKER_MODULE in sys.modules,
        "start_method": multiprocessing.get_start_method(),
        "is_mp_using_fork": LocalExecutor.is_mp_using_fork,
    }
    Path(os.environ[TASK_RESULT_ENV]).write_text(json.dumps(result))


def _wait_for_supervised_process(process) -> int:
    """Airflow supervisor socket을 drain하며 inner task를 제한 시간 안에 회수한다."""
    deadline = time.monotonic() + PROCESS_TIMEOUT_SECONDS
    timed_out = False
    try:
        while process._exit_code is None or process._open_sockets:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            process._service_subprocess(max_wait_time=min(0.1, remaining))

        if timed_out:
            with suppress(Exception):
                process.kill(signal.SIGKILL, force=True)
            cleanup_deadline = time.monotonic() + 5
            while process._exit_code is None and time.monotonic() < cleanup_deadline:
                process._service_subprocess(max_wait_time=0.1)
            raise TimeoutError("Airflow supervised task probe timed out")

        if process._exit_code is None:
            raise RuntimeError("Airflow supervised task probe has no exit code")
        return process._exit_code
    finally:
        process.selector.close()


def _local_executor_spawn_probe_worker(**_kwargs) -> None:
    """LocalExecutor의 실제 Process spawn 뒤 supervisor의 실제 inner fork를 실행한다."""
    from airflow.executors.local_executor import LocalExecutor
    from airflow.sdk.execution_time.supervisor import WatchedSubprocess

    worker_result = {
        "has_parent_stale_module": STALE_PARENT_MODULE in sys.modules,
        "start_method": multiprocessing.get_start_method(),
        "is_mp_using_fork": LocalExecutor.is_mp_using_fork,
    }
    sys.modules[CLEAN_WORKER_MODULE] = types.ModuleType(CLEAN_WORKER_MODULE)

    # Business workload만 probe로 바꾸고 worker Process 구성과 supervisor os.fork는
    # Airflow 3.2.1 production 구현을 그대로 통과한다.
    supervised = WatchedSubprocess.start(
        id=uuid.uuid4(),
        target=_supervised_task_probe,
    )
    worker_result["supervised_exit_code"] = _wait_for_supervised_process(supervised)
    Path(os.environ[WORKER_RESULT_ENV]).write_text(json.dumps(worker_result))


def _stop_worker(worker) -> None:
    """실패한 oracle worker가 test runner에 남지 않도록 단계적으로 종료한다."""
    if worker.is_alive():
        worker.terminate()
        worker.join(timeout=3)
    if worker.is_alive():
        worker.kill()
        worker.join(timeout=3)


def _run_airflow_spawn_oracle() -> None:
    """Scheduler parent부터 LocalExecutor worker와 task까지 실제 상속 경로를 검증한다."""
    import airflow
    from airflow.executors import local_executor
    from airflow.executors.local_executor import LocalExecutor

    if airflow.__version__ != "3.2.1":
        raise AssertionError(f"expected Airflow 3.2.1, got {airflow.__version__}")
    if multiprocessing.get_start_method() != "spawn":
        raise AssertionError("scheduler start method is not spawn")
    if LocalExecutor.is_mp_using_fork:
        raise AssertionError("LocalExecutor still reports fork worker creation")

    sys.modules[STALE_PARENT_MODULE] = types.ModuleType(STALE_PARENT_MODULE)
    original_run_worker = local_executor._run_worker
    executor = LocalExecutor(parallelism=1)
    workers = []
    try:
        executor.start()
        local_executor._run_worker = _local_executor_spawn_probe_worker
        executor._spawn_worker()
        workers = list(executor.workers.values())
        if len(workers) != 1:
            raise AssertionError(f"expected one LocalExecutor worker, got {len(workers)}")

        worker = workers[0]
        worker.join(timeout=PROCESS_TIMEOUT_SECONDS)
        if worker.is_alive():
            raise TimeoutError("LocalExecutor spawn probe worker timed out")
        if worker.exitcode != 0:
            raise RuntimeError(
                f"LocalExecutor spawn probe worker exited with {worker.exitcode}"
            )

        worker_result = json.loads(Path(os.environ[WORKER_RESULT_ENV]).read_text())
        task_result = json.loads(Path(os.environ[TASK_RESULT_ENV]).read_text())
        result = {
            "airflow_version": airflow.__version__,
            "parent_has_stale_module": STALE_PARENT_MODULE in sys.modules,
            "parent_start_method": multiprocessing.get_start_method(),
            "parent_is_mp_using_fork": LocalExecutor.is_mp_using_fork,
            "worker": worker_result,
            "task": task_result,
        }
        print(json.dumps(result))
    finally:
        local_executor._run_worker = original_run_worker
        for worker in workers:
            _stop_worker(worker)
            with suppress(ValueError):
                worker.close()
        if hasattr(executor, "activity_queue"):
            executor.activity_queue.close()
        if hasattr(executor, "result_queue"):
            executor.result_queue.close()


class Mat125RuntimeConfigTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.compose = yaml.safe_load(
            (REPO_ROOT / "docker-compose.yaml").read_text()
        )

    @staticmethod
    def _hook_environment(requested_method=None):
        environment = os.environ.copy()
        python_path = [str(REPO_ROOT / "config"), str(REPO_ROOT)]
        if environment.get("PYTHONPATH"):
            python_path.append(environment["PYTHONPATH"])
        environment["PYTHONPATH"] = os.pathsep.join(python_path)
        if requested_method is None:
            environment.pop(START_METHOD_ENV, None)
        else:
            environment[START_METHOD_ENV] = requested_method
        return environment

    def _run_hook_probe(self, source, requested_method=None):
        return subprocess.run(  # noqa: S603 - 고정 인자만 쓰는 호출
            [sys.executable, "-c", source],
            cwd=REPO_ROOT,
            env=self._hook_environment(requested_method),
            capture_output=True,
            text=True,
            timeout=PROCESS_TIMEOUT_SECONDS,
            check=False,
        )

    def test_only_scheduler_opts_into_spawn_worker_policy(self):
        services = self.compose["services"]
        common_environment = self.compose["x-airflow-common"]["environment"]
        scheduler_environment = services["airflow-scheduler"]["environment"]

        self.assertNotIn(REMOVED_CORE_ENV, common_environment)
        self.assertNotIn(REMOVED_CORE_ENV, scheduler_environment)
        self.assertEqual(scheduler_environment[START_METHOD_ENV], "spawn")
        for name in ("airflow-api-server", "airflow-dag-processor", "airflow-init"):
            with self.subTest(service_name=name):
                self.assertNotIn(START_METHOD_ENV, services[name]["environment"])
        for key, value in common_environment.items():
            with self.subTest(common_environment_key=key):
                self.assertEqual(scheduler_environment[key], value)

    def test_startup_hook_is_scoped_idempotent_and_fail_fast(self):
        probes = (
            (
                "no_opt_in",
                None,
                "import multiprocessing as mp; "
                "import airflow_local_settings; "
                "assert mp.get_start_method(allow_none=True) is None",
            ),
            (
                "select_spawn",
                "spawn",
                "import multiprocessing as mp; "
                "import airflow_local_settings; assert mp.get_start_method() == 'spawn'",
            ),
            (
                "spawn_is_idempotent",
                "spawn",
                "import multiprocessing as mp; mp.set_start_method('spawn'); "
                "import airflow_local_settings; assert mp.get_start_method() == 'spawn'",
            ),
            (
                "preselected_fork_fails",
                "spawn",
                "import multiprocessing as mp; mp.set_start_method('fork'); "
                "import airflow_local_settings",
            ),
            (
                "unsupported_opt_in_fails",
                "fork",
                "import airflow_local_settings",
            ),
        )
        for name, requested_method, source in probes:
            with self.subTest(name=name):
                completed = self._run_hook_probe(source, requested_method)
                if name.endswith("fails"):
                    self.assertNotEqual(completed.returncode, 0)
                    self.assertIn("RuntimeError", completed.stderr)
                else:
                    self.assertEqual(
                        completed.returncode,
                        0,
                        msg=completed.stdout + completed.stderr,
                    )

    def test_airflow_local_executor_spawn_isolates_scheduler_modules(self):
        with tempfile.TemporaryDirectory(prefix="mat125-oracle-") as temp_dir:
            environment = self._hook_environment("spawn")
            environment[WORKER_RESULT_ENV] = str(Path(temp_dir) / "worker.json")
            environment[TASK_RESULT_ENV] = str(Path(temp_dir) / "task.json")
            completed = subprocess.run(  # noqa: S603 -- 현재 인터프리터로 고정 oracle만 실행한다.
                [
                    sys.executable,
                    "-c",
                    "from tests.test_mat125_runtime_config import "
                    "_run_airflow_spawn_oracle; _run_airflow_spawn_oracle()",
                ],
                cwd=REPO_ROOT,
                env=environment,
                capture_output=True,
                text=True,
                timeout=PROCESS_TIMEOUT_SECONDS + 10,
                check=False,
            )

        self.assertEqual(
            completed.returncode,
            0,
            msg=completed.stdout + completed.stderr,
        )
        result = json.loads(completed.stdout.strip().splitlines()[-1])
        self.assertEqual(result["airflow_version"], "3.2.1")
        self.assertTrue(result["parent_has_stale_module"])
        self.assertEqual(result["parent_start_method"], "spawn")
        self.assertFalse(result["parent_is_mp_using_fork"])
        self.assertFalse(result["worker"]["has_parent_stale_module"])
        self.assertEqual(result["worker"]["start_method"], "spawn")
        self.assertFalse(result["worker"]["is_mp_using_fork"])
        self.assertEqual(result["worker"]["supervised_exit_code"], 0)
        self.assertFalse(result["task"]["has_parent_stale_module"])
        self.assertTrue(result["task"]["has_clean_worker_module"])
        self.assertEqual(result["task"]["start_method"], "spawn")
        self.assertFalse(result["task"]["is_mp_using_fork"])

    def test_local_executor_plugin_mount_and_metadata_volume_remain_configured(self):
        common = self.compose["x-airflow-common"]

        self.assertEqual(
            common["environment"]["AIRFLOW__CORE__EXECUTOR"],
            "LocalExecutor",
        )
        self.assertTrue(
            any(
                volume.rsplit(":", maxsplit=1)[-1] == "/opt/airflow/plugins"
                for volume in common["volumes"]
            )
        )

        volume_name = "airflow-postgres-db-volume"
        self.assertIn(volume_name, self.compose["volumes"])
        self.assertTrue(
            any(
                volume.split(":", maxsplit=1)
                == [volume_name, "/var/lib/postgresql/data"]
                for volume in self.compose["services"]["airflow-postgres"]["volumes"]
            )
        )


if __name__ == "__main__":
    unittest.main()
