from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class Mat62RuntimeConfigTests(unittest.TestCase):
    def test_purchase_item_settings_and_map_limit_are_exposed(self):
        env_example = (ROOT / ".env.example").read_text()
        compose = (ROOT / "docker-compose.yaml").read_text()
        for name in (
            "AIRFLOW__CORE__MAX_MAP_LENGTH",
            "NARA_GOODS_PURCHASE_ITEM_URL",
            "NARA_SERVICE_PURCHASE_ITEM_URL",
            "NARA_PURCHASE_ITEM_NUM_OF_ROWS",
            "NARA_PURCHASE_ITEM_TIMEOUT_SECONDS",
        ):
            with self.subTest(name=name):
                self.assertIn(name, env_example)
                self.assertIn(name, compose)


if __name__ == "__main__":
    unittest.main()
