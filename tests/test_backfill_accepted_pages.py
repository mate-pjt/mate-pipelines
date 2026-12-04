import copy
import unittest
from dataclasses import FrozenInstanceError, replace
from datetime import datetime

from mate_pipelines.backfill.accepted_pages import (
    NORMALIZATION_STATUSES,
    OPERATION_STATUSES,
    plan_missing_page_candidates,
)
from mate_pipelines.backfill.planning import KST, PlanningLimits, plan_date_range
from mate_pipelines.backfill.window_execution import WindowExecutionLimits


class AcceptedPagesTest(unittest.TestCase):
    def setUp(self):
        self.plan = plan_date_range("2026-09-01", "2026-09-01", request_id=1, attempt_id=1,
                                   page_size=10, limits=PlanningLimits(1, 1, 1000, 10000),
                                   eligible_end_exclusive=datetime(2026, 9, 3, tzinfo=KST))
        self.window = self.plan.windows[0]
        groups = [{"sourceOperation": g.source_operation, "queryType": g.query_type}
                  for g in sorted(self.plan.groups, key=lambda g: (g.source_operation, g.query_type))]
        self.snapshot = {"runId": 42, "operationStatus": "PENDING", "coveragePlan": {
            "version": 1, "windowStart": self.window.start.isoformat(),
            "windowEndExclusive": self.window.end_exclusive.isoformat(), "pageSize": 10,
            "expectedGroups": groups}, "groups": [{"group": g, "pages": []} for g in groups]}

    def run_plan(self, snapshot=None, **kwargs):
        return plan_missing_page_candidates(self.snapshot if snapshot is None else snapshot,
            expected_run_id=kwargs.pop("expected_run_id", 42), plan=self.plan, window=self.window,
            limits=kwargs.pop("limits", WindowExecutionLimits(60000, 100000)), **kwargs)

    def page(self, number=1, total=15, count=10, state="PROCESSED"):
        return {"pageNo": number, "totalCount": total, "itemCount": count, "normalizationStatus": state}

    def test_empty_groups_reserve_first_pages(self):
        result = self.run_plan()
        self.assertEqual(result.minimum_total_pages, 6)
        self.assertEqual(result.known_total_items, 0)
        self.assertTrue(result.follow_up_reconciliation_required)
        self.assertTrue(all(g.known_total is None and g.missing_candidates == (1,) for g in result.groups))

    def test_page_two_preserves_missing_first_and_total_once(self):
        self.snapshot["groups"][0]["pages"] = [self.page(2, 15, 5)]
        result = self.run_plan()
        self.assertEqual(result.groups[0].missing_candidates, (1,))
        self.assertEqual((result.minimum_total_pages, result.known_total_items), (7, 15))
        self.snapshot["groups"][0]["pages"].insert(0, self.page())
        self.assertEqual(self.run_plan().known_total_items, 15)

    def test_every_state_retains_acceptance_without_completion(self):
        for operation in OPERATION_STATUSES:
            for state in NORMALIZATION_STATUSES:
                with self.subTest(operation=operation, state=state):
                    self.snapshot["operationStatus"] = operation
                    self.snapshot["groups"][0]["pages"] = [self.page(1, 0, 0, state)]
                    result = self.run_plan()
                    self.assertEqual(result.operation_status, operation)
                    self.assertEqual(result.groups[0].missing_candidates, ())
                    self.assertEqual(result.groups[0].accepted_pages[0].normalization_status, state)
                    self.assertEqual(result.groups[0].normalization_recovery_required,
                                     state in {"FAILED", "PARTIALLY_PROCESSED"})
                    self.assertTrue(result.follow_up_reconciliation_required)

    def test_bad_page_values(self):
        invalid = {"pageNo": [True, "1", 0, 10001, 1.0],
                   "totalCount": [True, "15", -1, 2**63, 15.0, 100001],
                   "itemCount": [True, "10", -1, 11, 9, 10.0],
                   "normalizationStatus": ["UNKNOWN", None, []]}
        for field, values in invalid.items():
            for value in values:
                with self.subTest(field=field, value=value):
                    page = self.page()
                    page[field] = value
                    self.snapshot["groups"][0]["pages"] = [page]
                    with self.assertRaises(ValueError):
                        self.run_plan()

    def test_duplicate_order_drift_and_impossible_page(self):
        for pages in ([self.page(), self.page()], [self.page(2, 15, 5), self.page()],
                      [self.page(), self.page(2, 16, 6)], [self.page(2, 0, 0)],
                      [self.page(3, 15, 0)], [self.page()] * 10001):
            with self.subTest(pages=len(pages)):
                self.snapshot["groups"][0]["pages"] = pages
                with self.assertRaises(ValueError):
                    self.run_plan()

    def test_group_contract_rejections(self):
        for mode in ("missing", "duplicate", "order", "unknown", "expected_duplicate", "expected_missing"):
            value = copy.deepcopy(self.snapshot)
            if mode == "missing":
                value["groups"].pop()
            if mode == "duplicate":
                value["groups"][1] = value["groups"][0]
            if mode == "order":
                value["groups"].reverse()
            if mode == "unknown":
                value["groups"][0]["group"]["queryType"] = "UNKNOWN"
            if mode == "expected_duplicate":
                value["coveragePlan"]["expectedGroups"][1] = value["coveragePlan"]["expectedGroups"][0]
            if mode == "expected_missing":
                value["coveragePlan"]["expectedGroups"].pop()
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                self.run_plan(value)

    def test_header_and_plan_rejections(self):
        for field, values in {"runId": [True, 43, 0, 2**63, "42"],
                              "operationStatus": ["UNKNOWN", [], None]}.items():
            for value in values:
                data = copy.deepcopy(self.snapshot)
                data[field] = value
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    self.run_plan(data)
        for field, values in {"version": [True, 2, "1"], "pageSize": [True, 20, "10"],
                              "windowStart": ["2026-09-01T00:00:01+09:00", "2026-09-01T00:00:00"],
                              "windowEndExclusive": ["2026-09-03T00:00:00+09:00"]}.items():
            for value in values:
                data = copy.deepcopy(self.snapshot)
                data["coveragePlan"][field] = value
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    self.run_plan(data)
        for value in (True, "42", 0, 2**63):
            with self.assertRaises(ValueError):
                self.run_plan(expected_run_id=value)

    def test_timestamp_rejects_lossy_fraction_and_offset_formats(self):
        invalid = ["2026-09-01T00:00:00.0000001+09:00",
                   "2026-09-01T00:00:00.00000001+09:00",
                   "2026-09-01T00:00:00.000000001+09:00",
                   "2026-09-01T00:00:00.0000000000+09:00",
                   "2026-09-01T00:00:00+09:00:00",
                   "2026-09-01T00:00:00+09:00:00.000000001",
                   "2026-09-01T00:00:00+09:00.000000001",
                   "2026-09-01T00:00:00+09:00:01",
                   "2026-09-01 00:00:00+09:00",
                   "2026-09-01T00:00:00+0900",
                   "2026-09-01T00:00:00+08:60",
                   "2026-09-01T00:00:00+24:00",
                   "2026-02-30T00:00:00+09:00"]
        for timestamp in invalid:
            self.snapshot["coveragePlan"]["windowStart"] = timestamp
            with self.subTest(timestamp=timestamp), self.assertRaises(ValueError):
                self.run_plan()

    def test_timestamp_accepts_utc_and_zero_fraction_minute_offsets(self):
        for timestamp in ("2026-08-31T15:00:00Z", "2026-08-31T15:00:00.000000000Z",
                          "2026-09-01T00:00:00.0+09:00", "2026-09-01T00:00:00.000000000+09:00",
                          "2026-08-31T20:30:00+05:30", "2026-08-31T10:00:00-05:00"):
            self.snapshot["coveragePlan"]["windowStart"] = timestamp
            with self.subTest(timestamp=timestamp):
                self.assertEqual(self.run_plan().run_id, 42)

    def test_expected_groups_order_is_required(self):
        self.snapshot["coveragePlan"]["expectedGroups"] = list(
            reversed(self.snapshot["coveragePlan"]["expectedGroups"])
        )
        with self.assertRaises(ValueError):
            self.run_plan()

    def test_aggregate_limits_include_known_and_unknown_groups(self):
        self.snapshot["groups"][0]["pages"] = [self.page(2, 15, 5)]
        for limits in (WindowExecutionLimits(6, 100000), WindowExecutionLimits(60000, 14)):
            with self.assertRaises(ValueError):
                self.run_plan(limits=limits)
        self.assertEqual(self.run_plan(limits=WindowExecutionLimits(7, 15)).known_total_items, 15)

    def test_long_total_and_extra_fields_rejected(self):
        self.snapshot["groups"][0]["pages"] = [self.page(1, 2**63 - 1, 10)]
        with self.assertRaises(ValueError):
            self.run_plan()

    def test_full_sixty_thousand_page_boundary(self):
        self.plan = replace(self.plan, page_size=1)
        self.snapshot["coveragePlan"]["pageSize"] = 1
        for group in self.snapshot["groups"]:
            group["pages"] = [self.page(n, 10000, 1) for n in range(1, 10001)]
        result = self.run_plan()
        self.assertEqual((result.minimum_total_pages, result.known_total_items), (60000, 60000))
        self.assertTrue(all(not g.missing_candidates for g in result.groups))
        with self.assertRaises(ValueError):
            self.run_plan(limits=WindowExecutionLimits(59999, 100000))
        with self.assertRaises(FrozenInstanceError):
            result.operation_status = "COMPLETED"

    def test_hundred_thousand_item_boundary(self):
        self.snapshot["groups"][0]["pages"] = [self.page(1, 100000, 10)]
        self.assertEqual(self.run_plan().known_total_items, 100000)
        self.snapshot["groups"][1]["pages"] = [self.page(1, 1, 1)]
        with self.assertRaises(ValueError):
            self.run_plan()
        self.snapshot["groups"][0]["pages"] = []
        self.snapshot["raw"] = {}
        with self.assertRaises(ValueError):
            self.run_plan()


if __name__ == "__main__":
    unittest.main()
