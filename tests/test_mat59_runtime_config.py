import unittest
from pathlib import Path

import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
BUSINESS_URL_SETTINGS = (
    "NARA_BID_NOTICE_CONSTRUCTION_LIST_URL",
    "NARA_BID_NOTICE_GOODS_LIST_URL",
    "NARA_BID_NOTICE_SERVICE_LIST_URL",
)


class Mat59RuntimeConfigTests(unittest.TestCase):
    def test_env_example_declares_exact_business_url_settings(self):
        text = (REPO_ROOT / ".env.example").read_text()

        for setting in BUSINESS_URL_SETTINGS:
            with self.subTest(setting=setting):
                self.assertEqual(text.count(f"{setting}="), 1)
        self.assertNotIn("NARA_BID_NOTICE_LIST_URL=", text)
        self.assertNotIn("NARA_SERVICE_KEY=changeme", text)

    def test_compose_passes_exact_business_url_settings(self):
        text = (REPO_ROOT / "docker-compose.yaml").read_text()
        compose = yaml.safe_load(text)
        environment = compose["x-airflow-common"]["environment"]

        for setting in BUSINESS_URL_SETTINGS:
            with self.subTest(setting=setting):
                self.assertIn(setting, environment)
        self.assertNotIn("NARA_BID_NOTICE_LIST_URL", environment)

    def test_docs_describe_all_six_queries_and_three_operations(self):
        readme = (REPO_ROOT / "README.md").read_text()
        runbook = (REPO_ROOT / "docs" / "nara-local-runbook.md").read_text()

        self.assertIn("공사·물품·용역", readme)
        for contract_text in (
            "CONSTRUCTION의 REGISTERED_AT / CHANGED_AT 전체 페이지",
            "GOODS의 REGISTERED_AT / CHANGED_AT 전체 페이지",
            "SERVICE의 REGISTERED_AT / CHANGED_AT 전체 페이지",
            "GET_BID_PBLANC_LIST_INFO_CNSTWK",
            "GET_BID_PBLANC_LIST_INFO_THNG",
            "GET_BID_PBLANC_LIST_INFO_SERVC",
        ):
            with self.subTest(contract_text=contract_text):
                self.assertIn(contract_text, runbook)


if __name__ == "__main__":
    unittest.main()
