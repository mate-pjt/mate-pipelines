import json
import subprocess
import sys
import unittest
from uuid import NAMESPACE_URL, UUID, uuid5

from mate_pipelines.backfill.claim_key import CLAIM_NAMESPACE_V1, build_claim_key


class ClaimKeyTest(unittest.TestCase):
    def key(self, run="manual__2026-09-10T00:00:00+00:00", task="claim_window", index=-1):
        return build_claim_key(dag_run_id=run, logical_task_id=task, map_index=index)

    def test_v1_namespace_and_encoding_golden(self):
        self.assertEqual(str(CLAIM_NAMESPACE_V1), "773fc5e1-6615-5fb7-bc5d-c2778f5386dc")
        self.assertEqual(CLAIM_NAMESPACE_V1, uuid5(NAMESPACE_URL, "urn:mate:backfill:claim-key:v1"))
        self.assertEqual(self.key(), "23a861ba-ef6f-5cf7-9fb2-56e4957a5424")
        self.assertEqual(self.key("mate_range_attempt_1", "collect_window", -1), "871cf4b6-ee75-51a5-b1ea-fd22162017c9")
        self.assertEqual(self.key("mate_range_attempt_1", "collect_window", 0), "7ac9da5b-f1e0-594c-94dd-49c4a04cc3ed")
        self.assertEqual(self.key("한글", "수집", -1), "04cda9be-4396-5c79-b21b-5ef02d0f13b0")
        self.assertEqual(UUID(self.key()).version, 5)
        self.assertEqual(str(UUID(self.key())), self.key())

    def test_repeated_and_distinct_contexts(self):
        self.assertEqual(self.key(), self.key())
        variants = [self.key(), self.key(run="another_run"), self.key(task="another_task"),
                    self.key(index=0), self.key(index=1), self.key(index=2**31 - 1)]
        self.assertEqual(len(set(variants)), len(variants))

    def test_boundary_characters_and_unicode_are_not_normalized(self):
        pairs = [("a:b", "c"), ("a", "b:c"), ('a",', "b"), ("a", '",b'),
                 ("공고", "task"), ("é", "task"), ("e\u0301", "task"),
                 ("run", "task"), (" run", "task"), ("run ", "task"),
                 ("run", "task\n")]
        keys = [self.key(run=run, task=task) for run, task in pairs]
        self.assertEqual(len(keys), len(set(keys)))

    def test_identifier_types_lengths_and_blank(self):
        class StringSubclass(str):
            pass
        for value in (None, True, 1, [], {}, "", " ", "\t\n", "\u2003", "x" * 251, StringSubclass("run")):
            for field in ("dag_run_id", "logical_task_id"):
                args = {"dag_run_id": "run", "logical_task_id": "task", "map_index": -1}
                args[field] = value
                with self.subTest(field=field, value=repr(value)), self.assertRaises(ValueError):
                    build_claim_key(**args)
        self.assertNotEqual(self.key(run="x", task="x"), self.key(run="x" * 250, task="x" * 250))

    def test_map_types_and_bounds(self):
        class IntSubclass(int):
            pass
        for value in (None, True, False, "0", 0.0, -2, 2**31, [], IntSubclass(1)):
            with self.subTest(value=repr(value)), self.assertRaises(ValueError):
                self.key(index=value)

    def test_retry_number_is_not_an_input(self):
        with self.assertRaises(TypeError):
            build_claim_key(dag_run_id="run", logical_task_id="task", map_index=-1, try_number=2)

    def test_separate_process_reproduces_key_without_runtime_imports(self):
        code = (
            "import json,sys; from mate_pipelines.backfill.claim_key import build_claim_key; "
            "print(json.dumps([build_claim_key(dag_run_id='공고:run', logical_task_id='group.task', map_index=-1), "
            "any(name.split('.')[0] in {'airflow','requests'} for name in sys.modules)]))"
        )
        result = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True, timeout=10)  # noqa: S603 - 고정 인자만 쓰는 호출
        self.assertEqual(json.loads(result.stdout), [self.key(run="공고:run", task="group.task"), False])
        self.assertEqual(result.stderr, "")


if __name__ == "__main__":
    unittest.main()
