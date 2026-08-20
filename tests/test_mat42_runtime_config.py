import unittest
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]


class Mat42RuntimeConfigTests(unittest.TestCase):
    def test_env_example_documents_base_amount_contract(self):
        text = (REPO_ROOT / ".env.example").read_text()
        for setting in (
            "NARA_CONSTRUCTION_BASE_AMOUNT_URL=",
            "NARA_GOODS_BASE_AMOUNT_URL=",
            "NARA_SERVICE_BASE_AMOUNT_URL=",
            "NARA_BID_PRICE_CALCULATION_A_URL=",
            "NARA_BASE_AMOUNT_NUM_OF_ROWS=999",
            "NARA_BASE_AMOUNT_TIMEOUT_SECONDS=10",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, text)
        self.assertNotIn("NARA_SERVICE_KEY=changeme", text)

    def test_compose_exposes_base_amount_settings_and_correct_ui_port(self):
        text = (REPO_ROOT / "docker-compose.yaml").read_text()
        for setting in (
            "NARA_CONSTRUCTION_BASE_AMOUNT_URL:",
            "NARA_GOODS_BASE_AMOUNT_URL:",
            "NARA_SERVICE_BASE_AMOUNT_URL:",
            "NARA_BID_PRICE_CALCULATION_A_URL:",
            "NARA_BASE_AMOUNT_NUM_OF_ROWS:",
            "NARA_BASE_AMOUNT_TIMEOUT_SECONDS:",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, text)
        self.assertIn('- "8081:8080"', text)

    def test_documented_ui_port_matches_compose(self):
        for filename in ("README.md", "docs/nara-local-runbook.md"):
            with self.subTest(filename=filename):
                self.assertIn("http://localhost:8081", (REPO_ROOT / filename).read_text())


if __name__ == "__main__":
    unittest.main()
