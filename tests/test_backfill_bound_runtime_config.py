import os
import unittest
from unittest.mock import patch

from mate_pipelines.backfill.bound_runtime_config import load_bound_runtime


class BoundRuntimeConfigTests(unittest.TestCase):
    def test_existing_registry_defaults_and_task_only_overrides(self):
        environment = {"MATE_BACKEND_BASE_URL": "https://backend.invalid", "NARA_SERVICE_KEY": "fixture-key",
            "NARA_LICENSE_LIMIT_URL": "http://fixture.invalid/license", "NARA_CONSTRUCTION_BASE_AMOUNT_URL": "http://fixture.invalid/base"}
        with patch.dict(os.environ, environment, clear=True):
            runtime = load_bound_runtime()
        self.assertEqual(runtime.source_urls["LICENSE_LIMIT"], environment["NARA_LICENSE_LIMIT_URL"])
        self.assertEqual(
            runtime.source_urls["BASE_AMOUNT:CONSTRUCTION"], environment["NARA_CONSTRUCTION_BASE_AMOUNT_URL"]
        )
        self.assertTrue(runtime.source_urls["BID_RESULT"].startswith("https://apis.data.go.kr/"))
        self.assertIn("PURCHASE_ITEM:GOODS", runtime.source_urls)
        self.assertIn("PURCHASE_ITEM:SERVICE", runtime.source_urls)
        self.assertNotIn("fixture-key", repr(runtime))

    def test_runtime_needs_server_credentials_not_conf(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(RuntimeError):
                load_bound_runtime()
