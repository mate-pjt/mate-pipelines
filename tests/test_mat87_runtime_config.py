from pathlib import Path
import unittest

import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
EXECUTION_API_URL = "http://airflow-api-server:8080/execution/"


class Mat87RuntimeConfigTests(unittest.TestCase):
    def test_split_airflow_services_use_internal_execution_api_url(self):
        compose = yaml.safe_load((REPO_ROOT / "docker-compose.yaml").read_text())

        self.assertEqual(
            compose["x-airflow-common"]["environment"][
                "AIRFLOW__CORE__EXECUTION_API_SERVER_URL"
            ],
            EXECUTION_API_URL,
        )
        for service_name in (
            "airflow-api-server",
            "airflow-scheduler",
            "airflow-dag-processor",
        ):
            with self.subTest(service_name=service_name):
                self.assertEqual(
                    compose["services"][service_name]["environment"][
                        "AIRFLOW__CORE__EXECUTION_API_SERVER_URL"
                    ],
                    EXECUTION_API_URL,
                )

    def test_compose_file_and_git_attribute_keep_lf_line_endings(self):
        compose_path = REPO_ROOT / "docker-compose.yaml"
        self.assertNotIn(b"\r", compose_path.read_bytes())

        attributes = (REPO_ROOT / ".gitattributes").read_text().splitlines()
        self.assertIn("docker-compose.yaml text eol=lf", attributes)

    def test_documented_compose_validation_is_quiet(self):
        quiet_command = "docker compose --env-file .env config --quiet"

        for relative_path in (
            "README.md",
            "docs/nara-local-runbook.md",
            "implementation_plan.md",
        ):
            with self.subTest(relative_path=relative_path):
                text = (REPO_ROOT / relative_path).read_text()
                self.assertIn(quiet_command, text)
                self.assertNotIn("docker compose --env-file .env config\n", text)


if __name__ == "__main__":
    unittest.main()
