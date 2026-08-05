import unittest
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]


class Mat51RuntimeConfigTests(unittest.TestCase):
    def test_readme_lists_current_operational_dags(self):
        text = (REPO_ROOT / "README.md").read_text()

        self.assertIn("`nara_bid_notice_enrichment_sync`", text)
        self.assertIn("`nara_bid_notice_license_limit_target_sync`", text)
        self.assertNotIn("- `nara_bid_incremental_sync`:", text)
        self.assertNotIn("- `nara_bid_notice_license_limit_sync`:", text)

    def test_runbook_describes_integrated_registered_and_changed_flow(self):
        text = (REPO_ROOT / "docs" / "nara-local-runbook.md").read_text()

        for contract_text in (
            "REGISTERED_AT 전체 페이지",
            "CHANGED_AT 전체 페이지",
            "BID_NOTICE_LIST readiness",
            "BID_NOTICE_LIST complete",
            "nara_bid_notice_license_limit_target_sync",
        ):
            with self.subTest(contract_text=contract_text):
                self.assertIn(contract_text, text)
        self.assertNotIn("### `nara_bid_incremental_sync`", text)
        self.assertNotIn("### `nara_bid_notice_license_limit_sync`", text)


if __name__ == "__main__":
    unittest.main()
