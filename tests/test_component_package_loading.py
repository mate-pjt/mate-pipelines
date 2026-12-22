import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
COMPONENTS = PROJECT_ROOT / "components"
PLUGINS = PROJECT_ROOT / "plugins"
CONTAINER_COMPONENTS = "/opt/airflow/components"
SITE_PACKAGES = "/home/airflow/.local/lib/python3.13/site-packages"
EXPECTED_DAGS = {
    "mate-base-amount-manual",
    "mate-base-amount-recheck",
    "mate-base-amount-window",
    "mate-bid-result-backfill",
    "mate-bid-result-sync",
    "nara_bid_backfill_sync",
    "nara_bid_notice_enrichment_recovery",
    "nara_bid_notice_enrichment_sync",
    "nara_bid_notice_license_limit_target_sync",
    "nara_bid_notice_purchase_item_manual",
    "nara_industry_master_sync",
}


class ComponentPackageLoadingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yaml").read_text())

    def _run_fresh_process(self, source):
        # 배포 설정의 components 경로만 저장소 mount에 대응시킨다. tests의
        # sys.path나 호출자의 PYTHONPATH를 물려주면 실제 경로 누락을 숨길 수 있다.
        python_path = self.compose["x-airflow-common"]["environment"]["PYTHONPATH"]
        python_path = python_path.replace(CONTAINER_COMPONENTS, str(COMPONENTS))
        with tempfile.TemporaryDirectory(prefix="mat219-loading-") as directory:
            script = Path(directory) / "probe.py"
            script.write_text(textwrap.dedent(source))
            environment = {
                key: value
                for key, value in os.environ.items()
                if not key.startswith(("AIRFLOW", "MATE_", "NARA_", "PYTHON"))
            }
            environment.update({
                "PYTHONPATH": python_path,
                "PYTHONDONTWRITEBYTECODE": "1",
                "AIRFLOW_HOME": str(Path(directory) / "airflow"),
                "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
                "AIRFLOW__CORE__DAGS_FOLDER": str(PROJECT_ROOT / "dags"),
                "AIRFLOW__CORE__PLUGINS_FOLDER": str(PLUGINS),
                "MATE_BACKEND_BASE_URL": "http://backend.test",
                "MATE_BACKEND_INGESTION_TOKEN": "test-token",
                "MAT219_COMPONENTS": str(COMPONENTS),
            })
            completed = subprocess.run(  # noqa: S603 - 고정 인자만 쓰는 호출
                [sys.executable, str(script)],
                cwd=directory,
                env=environment,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
        return json.loads(completed.stdout.strip().splitlines()[-1])

    def test_plugins_do_not_contain_general_python_sources_or_links(self):
        self.assertTrue((COMPONENTS / "mate_pipelines" / "__init__.py").is_file())
        self.assertFalse((COMPONENTS / "__init__.py").exists())
        self.assertTrue(PLUGINS.is_dir())
        self.assertEqual(list(PLUGINS.rglob("*.py")), [])
        self.assertEqual([path for path in PLUGINS.rglob("*") if path.is_symlink()], [])

    def test_all_airflow_services_share_the_component_mount_and_python_path(self):
        common = self.compose["x-airflow-common"]
        python_path = common["environment"]["PYTHONPATH"]
        self.assertIn(CONTAINER_COMPONENTS, python_path.split(":"))
        self.assertIn(SITE_PACKAGES, python_path.split(":"))
        for name in (
            "airflow-init", "airflow-scheduler", "airflow-dag-processor", "airflow-api-server"
        ):
            with self.subTest(service=name):
                service = self.compose["services"][name]
                self.assertEqual(service["environment"]["PYTHONPATH"], python_path)
                for folder in ("components", "plugins", "dags", "config"):
                    self.assertIn(
                        "${AIRFLOW_PROJ_DIR:-.}/" + folder + ":/opt/airflow/" + folder,
                        service["volumes"],
                    )
                self.assertNotEqual(
                    service["environment"].get("AIRFLOW__CORE__PLUGINS_FOLDER"),
                    CONTAINER_COMPONENTS,
                )
        init_command = self.compose["services"]["airflow-init"]["command"][-1]
        for command in ("mkdir -p", "chown -R"):
            lines = [line for line in init_command.splitlines() if command in line]
            self.assertEqual(len(lines), 1)
            self.assertIn("/sources/components", lines[0])

    def test_ci_runs_for_components_and_keeps_image_site_packages(self):
        # BaseLoader는 YAML 1.1의 'on' -> bool 변환 없이 GitHub Actions 키를 읽는다.
        ci = yaml.load(
            (PROJECT_ROOT / ".github" / "workflows" / "ci.yml").read_text(),
            Loader=yaml.BaseLoader,  # noqa: S506 - BaseLoader는 문자열만 만든다
        )
        for event in ("pull_request", "push"):
            # 모든 PR/main 변경을 검사하므로 components 및 workflow 자체도 누락되지 않는다.
            self.assertNotIn("paths", ci["on"][event] or {})
        job = ci["jobs"]["verify"]
        self.assertIn(SITE_PACKAGES, (PROJECT_ROOT / "Dockerfile").read_text())
        check = next(step for step in job["steps"] if step["name"] == "Full unittest and DAG QC in immutable image")
        self.assertEqual(check["run"], "bash ops/ci/verify_image.sh")

    def test_fresh_dag_import_and_plugin_scan_do_not_duplicate_project_modules(self):
        result = self._run_fresh_process('''
            from collections import defaultdict
            import json
            import os
            from pathlib import Path
            import sys

            import airflow
            from airflow import plugins_manager
            from airflow.models import DagBag

            assert airflow.__version__ == "3.2.1"
            components = Path(os.environ["MAT219_COMPONENTS"]).resolve()
            executions = []
            def profile(frame, event, arg):
                if event == "call" and Path(frame.f_code.co_filename).is_relative_to(components):
                    executions.append(frame.f_code.co_filename)

            sys.setprofile(profile)
            try:
                plugins, import_errors = plugins_manager._load_plugins_from_plugin_directory(
                    os.environ["AIRFLOW__CORE__PLUGINS_FOLDER"]
                )
            finally:
                sys.setprofile(None)
            assert not executions, executions
            assert not import_errors, import_errors
            assert not plugins, plugins
            assert not any(name == "mate_pipelines" or name.startswith("mate_pipelines.") for name in sys.modules)

            import mate_pipelines
            assert Path(mate_pipelines.__file__).resolve().is_relative_to(components)
            bag = DagBag(os.environ["AIRFLOW__CORE__DAGS_FOLDER"], include_examples=False)
            assert not bag.import_errors, bag.import_errors
            project_modules = defaultdict(list)
            for name, module in list(sys.modules.items()):
                filename = getattr(module, "__file__", None)
                if filename and Path(filename).resolve().is_relative_to(components):
                    project_modules[str(Path(filename).resolve())].append(name)
            duplicates = {path: names for path, names in project_modules.items() if len(names) > 1}
            assert not duplicates, duplicates
            assert all(
                name == "mate_pipelines" or name.startswith("mate_pipelines.")
                for names in project_modules.values() for name in names
            )
            from mate_pipelines.backend import industry_master_client
            from mate_pipelines.industry_master import sync_flow, sync_runtime
            assert all(Path(module.__file__).resolve().is_relative_to(components)
                       for module in (industry_master_client, sync_flow, sync_runtime))
            assert "tests" not in sys.modules
            print(json.dumps({
                "dags": sorted(bag.dags),
                "project_files": len(project_modules),
                "plugin_executions": len(executions),
            }))
        ''')
        self.assertEqual(set(result["dags"]), EXPECTED_DAGS)
        self.assertGreater(result["project_files"], 0)
        self.assertEqual(result["plugin_executions"], 0)

    def test_spawn_child_imports_components_without_test_bootstrap(self):
        result = self._run_fresh_process('''
            import json
            import multiprocessing
            import os
            from pathlib import Path
            import sys

            def child(connection):
                import mate_pipelines
                from mate_pipelines.bid_notice_enrichment import collection_run_flow
                connection.send({
                    "package": mate_pipelines.__file__,
                    "flow": collection_run_flow.__file__,
                    "start_method": multiprocessing.get_start_method(),
                    "tests_loaded": "tests" in sys.modules,
                })
                connection.close()

            if __name__ == "__main__":
                context = multiprocessing.get_context("spawn")
                receiver, sender = context.Pipe(duplex=False)
                process = context.Process(target=child, args=(sender,))
                process.start()
                sender.close()
                try:
                    assert receiver.poll(40), "spawn child did not return import evidence"
                    result = receiver.recv()
                    process.join(timeout=5)
                    assert process.exitcode == 0, process.exitcode
                finally:
                    if process.is_alive():
                        process.kill()
                        process.join(timeout=5)
                    receiver.close()
                    process.close()
                components = Path(os.environ["MAT219_COMPONENTS"]).resolve()
                assert Path(result["package"]).resolve().is_relative_to(components)
                assert Path(result["flow"]).resolve().is_relative_to(components)
                assert "tests" not in sys.modules
                print(json.dumps(result))
        ''')
        self.assertEqual(result["start_method"], "spawn")
        self.assertFalse(result["tests_loaded"])


if __name__ == "__main__":
    unittest.main()
