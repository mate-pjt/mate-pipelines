import json
import subprocess
import sys
import unittest
from uuid import NAMESPACE_URL, UUID, uuid5

from mate_pipelines.backfill.renewal_key import RENEWAL_NAMESPACE_V1, build_renewal_key


class RenewalKeyTest(unittest.TestCase):
    def test_namespace_and_literal_v1_goldens(self):
        self.assertEqual(str(RENEWAL_NAMESPACE_V1), "47ea78fd-b043-5b51-9bf8-250e1c3f1eff")
        self.assertEqual(RENEWAL_NAMESPACE_V1, uuid5(NAMESPACE_URL, "urn:mate:backfill:renewal-key:v1"))
        self.assertNotEqual(str(RENEWAL_NAMESPACE_V1), "773fc5e1-6615-5fb7-bc5d-c2778f5386dc")
        cases = [((1, 1, 1), "528d208c-a72e-5698-aab7-4c33b9d9e5d2"),
                 ((1, 1, 2), "cb6e0968-9cc1-554f-8728-d23d8d634db6"),
                 ((2, 1, 1), "08cb67c3-d538-5512-a58e-c55b3161e690"),
                 ((1, 2, 1), "a47338ce-cb25-5077-a2c2-2b81977da692"),
                 ((2**63 - 1,) * 3, "8f835c46-6d29-523c-a1b4-5a3e971a656a")]
        for (attempt, generation, sequence), expected in cases:
            with self.subTest(attempt=attempt, generation=generation, sequence=sequence):
                args = dict(attempt_id=attempt, generation=generation, renewal_sequence=sequence)
                self.assertEqual(build_renewal_key(**args), expected)
                self.assertEqual(build_renewal_key(**args), expected)
                self.assertEqual(UUID(expected).version, 5)
                self.assertEqual(str(UUID(expected)), expected)

    def test_each_input_requires_positive_exact_long(self):
        class IntSubclass(int):
            pass
        for field in ("attempt_id", "generation", "renewal_sequence"):
            for value in (None, True, False, 0, -1, 2**63, "1", 1.0, [], {}, IntSubclass(1)):
                args = dict(attempt_id=1, generation=1, renewal_sequence=1)
                args[field] = value
                with self.subTest(field=field, value=repr(value)), self.assertRaises(ValueError):
                    build_renewal_key(**args)

    def test_separate_process_reproduces_literal_without_runtime_imports(self):
        code = (
            "import json,sys; from mate_pipelines.backfill.renewal_key import build_renewal_key; "
            "print(json.dumps([build_renewal_key(attempt_id=1,generation=1,renewal_sequence=1), "
            "any(name.split('.')[0] in {'airflow','requests'} for name in sys.modules)]))"
        )
        result = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True, timeout=10)  # noqa: S603 - 고정 인자만 쓰는 호출
        self.assertEqual(json.loads(result.stdout), ["528d208c-a72e-5698-aab7-4c33b9d9e5d2", False])
        self.assertEqual(result.stderr, "")


if __name__ == "__main__":
    unittest.main()
