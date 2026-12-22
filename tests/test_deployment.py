"""운영 패키징과 기동 guard를 합성 설정으로 검증한다. 실제 수집 API는 호출하지 않는다."""

import base64
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
ENTRYPOINT_PATH = ROOT / "ops/runtime/entrypoint.py"
SPEC = importlib.util.spec_from_file_location("mate_runtime_entrypoint", ENTRYPOINT_PATH)
ENTRYPOINT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ENTRYPOINT)


def synthetic_environment():
    """실서버·비밀값과 무관한 guard 통과 입력을 만든다. 접속 작업은 하지 않는다."""
    return {
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "postgresql+psycopg2://fixture:synthetic@metadata.invalid/airflow",
        "AIRFLOW__API_AUTH__JWT_SECRET": "synthetic-signing-key-not-a-secret-0000",
        "AIRFLOW__CORE__FERNET_KEY": base64.urlsafe_b64encode(b"x" * 32).decode(),
        "AIRFLOW__CORE__AUTH_MANAGER": "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
        "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
        "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "true",
        "MATE_BACKEND_BASE_URL": "https://backend.invalid",
        "MATE_BACKEND_INGESTION_TOKEN": "synthetic-ingestion-not-a-secret",
        "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": "http://execution.invalid:8080/execution/",
    }


class RuntimeEntrypointTests(unittest.TestCase):
    def test_only_scheduler_sets_spawn_and_does_not_mutate_caller(self):
        for role in ("scheduler", "dag-processor", "api-server"):
            with self.subTest(role=role):
                original = synthetic_environment() | {ENTRYPOINT.SPAWN_SETTING: "fork"}
                checked = ENTRYPOINT.checked_environment([role], original)
                self.assertEqual(original[ENTRYPOINT.SPAWN_SETTING], "fork")
                self.assertEqual(checked.get(ENTRYPOINT.SPAWN_SETTING), "spawn" if role == "scheduler" else None)

    def test_default_version_does_not_require_credentials_or_connect(self):
        self.assertEqual(ENTRYPOINT.checked_environment(["version"], {}), {"CONNECTION_CHECK_MAX_COUNT": "0"})

    def test_implicit_migration_user_creation_and_pip_even_false_are_rejected(self):
        for key in ENTRYPOINT.AUTOMATIC_ACTIONS:
            for value in ("true", "false", "0", "extra-package"):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    ENTRYPOINT.checked_environment(["version"], {key: value})

    def test_empty_config_cannot_start_service(self):
        with self.assertRaises(ValueError):
            ENTRYPOINT.checked_environment(["scheduler"], {})

    def test_each_required_setting_is_mandatory(self):
        for key in synthetic_environment():
            environment = synthetic_environment()
            environment.pop(key)
            with self.subTest(key=key), self.assertRaises(ValueError):
                ENTRYPOINT.checked_environment(["scheduler"], environment)

    def test_indirect_override_cannot_change_validated_secret(self):
        for key in synthetic_environment():
            for suffix in ("_CMD", "_SECRET"):
                with self.subTest(key=key, suffix=suffix), self.assertRaises(ValueError):
                    ENTRYPOINT.checked_environment(["scheduler"], synthetic_environment() | {key + suffix: "fixture"})

    def test_development_database_auth_and_mutated_invariants_are_rejected(self):
        invalid_values = {
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": [
                "sqlite:////tmp/airflow.db",
                "postgresql://airflow:airflow@db/airflow",
                "postgresql://fixture:synthetic@db/",
                "postgresql://db/airflow",
            ],
            "AIRFLOW__API_AUTH__JWT_SECRET": ["dev-only-change-me"],
            "AIRFLOW__CORE__FERNET_KEY": ["invalid-key"],
            "AIRFLOW__CORE__AUTH_MANAGER": [
                "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
            ],
            "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS": ["true"],
            "AIRFLOW__CORE__EXECUTOR": ["CeleryExecutor"],
            "AIRFLOW__CORE__LOAD_EXAMPLES": ["true"],
            "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": ["false"],
            "MATE_BACKEND_BASE_URL": [
                "https://api-test.mate-bid.com",
                "not-a-url",
                "https://user:pass@backend.invalid",
            ],
        }
        for key, values in invalid_values.items():
            for value in values:
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    ENTRYPOINT.checked_environment(["scheduler"], synthetic_environment() | {key: value})

    def test_explicit_db_migration_does_not_need_backend_and_is_not_implicit(self):
        environment = {k: v for k, v in synthetic_environment().items() if not k.startswith("MATE_BACKEND")}
        result = ENTRYPOINT.checked_environment(["db", "migrate"], environment)
        self.assertNotIn("_AIRFLOW_DB_MIGRATE", result)
        self.assertNotIn(ENTRYPOINT.SPAWN_SETTING, result)

    def test_shell_standalone_or_missing_command_is_not_runtime_default(self):
        for arguments in ([], ["bash"], ["python"], ["standalone"], ["celery", "worker"]):
            with self.subTest(arguments=arguments), self.assertRaises(ValueError):
                ENTRYPOINT.checked_environment(arguments, synthetic_environment())

    def test_entrypoint_execs_official_entrypoint_once_with_exact_args(self):
        with patch.object(sys, "argv", [str(ENTRYPOINT_PATH), "scheduler", "--num-runs", "1"]), \
                patch.dict(os.environ, synthetic_environment(), clear=True), patch.object(os, "execve") as execute:
            ENTRYPOINT.main()
        execute.assert_called_once()
        executable, arguments, environment = execute.call_args.args
        self.assertEqual(executable, "/entrypoint")
        self.assertEqual(arguments, ["/entrypoint", "scheduler", "--num-runs", "1"])
        self.assertEqual(environment[ENTRYPOINT.SPAWN_SETTING], "spawn")

    def test_failure_emits_neither_secret_nor_traceback(self):
        completed = subprocess.run(  # noqa: S603 - 고정 인자만 쓰는 호출
            [sys.executable, str(ENTRYPOINT_PATH), "scheduler"],
            env={"PATH": os.environ["PATH"], "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "synthetic-private-value"},
            text=True, capture_output=True, timeout=15, check=False,
        )
        self.assertEqual(completed.returncode, 2)
        self.assertNotIn("synthetic-private-value", completed.stdout + completed.stderr)
        self.assertNotIn("Traceback", completed.stderr)


class RuntimePackagingTests(unittest.TestCase):
    def test_base_is_pinned_and_no_startup_install_is_added(self):
        dockerfile = (ROOT / "Dockerfile").read_text()
        self.assertIn(
            "FROM "
            "apache/airflow:3.2.1-python3.13@sha256:069285a766069fc32c6c3a6d6dafc3838936d8b9e71e9e2184126d96b2b8452a "
            "AS base",
            dockerfile,
        )
        self.assertIn(
            'ENTRYPOINT ["/usr/bin/dumb-init", "--", "python", "/opt/mate/ops/runtime/entrypoint.py"]', dockerfile
        )
        self.assertIn('CMD ["version"]', dockerfile)
        self.assertIn("USER 50000:0", dockerfile)
        self.assertIn("check_dependencies.py && python -m pip check", dockerfile)
        self.assertNotIn("pip install", dockerfile)
        packaged = dockerfile.split("FROM packaged AS verification")[0]
        self.assertNotIn("COPY . ", packaged)
        self.assertNotIn("COPY tests", packaged)
        self.assertNotIn("COPY docker-compose", packaged)
        self.assertTrue(dockerfile.rstrip().endswith("FROM packaged AS runtime"))

    def test_collection_code_is_the_only_and_last_layer_of_the_runtime(self):
        """배포가 마지막 레이어만 비교해 재시작 여부를 정하므로, 코드 뒤나 다른 레이어에 섞이면 안 된다."""
        stages = (ROOT / "Dockerfile").read_text().split("\nFROM ")
        packaged = next(stage for stage in stages if stage.startswith("base AS packaged\n"))
        layers = [line for line in packaged.splitlines() if line.startswith(("COPY ", "RUN ", "ADD "))]
        self.assertEqual(layers[-1], "COPY --from=code /code/ /opt/mate/",
                         "Dockerfile의 packaged 단계에서 코드 COPY를 마지막 레이어로 되돌리세요.")
        for line in layers[:-1]:
            self.assertNotRegex(line, r"\b(dags|components)/")
        code = next(stage for stage in stages if stage.startswith("base AS code\n"))
        copied = [line.split()[-1] for line in code.splitlines() if line.startswith("COPY ")]
        self.assertEqual(copied, ["/code/dags/", "/code/components/"])
        self.assertTrue(stages[-1].startswith("packaged AS runtime"))
        self.assertEqual([line for line in stages[-1].splitlines()[1:] if line.strip()], [])

    def test_docker_context_has_no_directory_or_glob_exceptions(self):
        rules = [line for line in (ROOT / ".dockerignore").read_text().splitlines()
                 if line and not line.startswith("#")]
        self.assertEqual(rules[0], "**")
        expected = {
            "Dockerfile",
            ".dockerignore",
            "docker-compose.yaml",
            ".github/workflows/ci.yml",
            ".env.example",
            ".gitattributes",
            "README.md",
            "implementation_plan.md",
            "docs/nara-local-runbook.md",
            "tests/fixtures/range_e2e/docker-compose.yaml",
            "tests/fixtures/mat262-wire-contract.json",
            "dags/.airflowignore",
        }
        for directory in ("dags", "components", "config", "plugins", "tests", "ops/runtime"):
            expected.update(path.relative_to(ROOT).as_posix() for path in (ROOT / directory).rglob("*")
                            if path.is_file() and (path.suffix == ".py" or path.name == ".gitkeep"))
        self.assertEqual(set(rules[1:]), {"!" + name for name in expected})
        self.assertEqual(len(rules), len(expected) + 1)
        self.assertIn("!components/mate_pipelines/backend/industry_master_client.py", rules)
        self.assertIn("!tests/fixtures/industry_master_completion_runtime_dag.py", rules)
        for rule in rules[1:]:
            self.assertNotRegex(rule, r"[*?\[\]]")
            self.assertFalse(rule.endswith("/"))
        for forbidden in (".env", "config/.env", "logs/task.log", ".git/config", "airflow.db"):
            self.assertNotIn("!" + forbidden, rules)

    @unittest.skipUnless(os.environ.get("MATE_RUNTIME_IMAGE_QC") == "1", "requires built verification image")
    def test_image_imports_real_packaged_code_and_scheduler_hook_without_test_bootstrap(self):
        with tempfile.TemporaryDirectory(prefix="mate-image-import-") as directory:
            environment = {key: value for key, value in os.environ.items()
                           if not key.startswith(("MATE_", "NARA_", "AIRFLOW__DATABASE", "AIRFLOW__CORE__AUTH"))}
            environment.update({"AIRFLOW_HOME": directory, "MATE_AIRFLOW_LOCAL_EXECUTOR_START_METHOD": "spawn"})
            source = '''
import json, multiprocessing, sys
from pathlib import Path
import airflow
import mate_pipelines
import airflow_local_settings
import log_config
from airflow.executors.local_executor import LocalExecutor
from airflow.models import DagBag
assert airflow.__version__ == "3.2.1"
assert Path(mate_pipelines.__file__).is_relative_to("/opt/mate/components")
assert Path(airflow_local_settings.__file__).is_relative_to("/opt/mate/config")
assert Path(log_config.__file__).is_relative_to("/opt/mate/config")
assert "tests" not in sys.modules
assert multiprocessing.get_start_method() == "spawn"
assert not LocalExecutor.is_mp_using_fork
bag = DagBag("/opt/mate/dags", include_examples=False)
assert not bag.import_errors, bag.import_errors
print(json.dumps({"dags": sorted(bag.dags), "spawn": multiprocessing.get_start_method()}))
'''
            result = subprocess.run([sys.executable, "-c", source], cwd=directory, env=environment,  # noqa: S603 - 고정 인자만 쓰는 호출
                                    capture_output=True, text=True, timeout=60, check=False)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        evidence = json.loads(result.stdout.strip().splitlines()[-1])
        from tests.test_component_package_loading import EXPECTED_DAGS
        self.assertEqual(set(evidence["dags"]), EXPECTED_DAGS)
        self.assertEqual(evidence["spawn"], "spawn")


if __name__ == "__main__":
    unittest.main()
