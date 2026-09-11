from dataclasses import replace
from datetime import datetime, timedelta, timezone
import unittest

from mate_pipelines.backfill.planning import (
    BackfillGroup,
    KST,
    PlanningLimits,
    SUPPORTED_GROUPS,
    plan_date_range,
    plan_range,
)


class BackfillPlanningTests(unittest.TestCase):
    def setUp(self):
        self.options = {
            "request_id": "request-85",
            "attempt_id": "attempt-1",
            "page_size": 100,
            "limits": PlanningLimits(max_windows=31, batch_size=2, max_page_size=999, max_pages_per_group=10),
            "eligible_end_exclusive": datetime(2026, 9, 10, tzinfo=KST),
        }

    def plan(self, **options):
        return plan_date_range("2026-09-01", "2026-09-03", **(self.options | options))

    def test_inclusive_dates_cover_every_day_in_bounded_batches(self):
        plan = self.plan()
        self.assertEqual(len(plan.windows), 3)
        self.assertEqual([len(batch) for batch in plan.window_batches()], [2, 1])
        self.assertEqual(tuple(window for batch in plan.window_batches() for window in batch), plan.windows)
        self.assertEqual(plan.windows[0].start.isoformat(), "2026-09-01T00:00:00+09:00")
        self.assertEqual(plan.windows[-1].end_exclusive.isoformat(), "2026-09-04T00:00:00+09:00")
        for left, right in zip(plan.windows, plan.windows[1:]):
            self.assertEqual(left.end_exclusive, right.start)
            self.assertEqual(left.end_exclusive - left.start, timedelta(days=1))
        self.assertEqual(len(plan.groups), 6)
        self.assertEqual(len({group.source_operation for group in plan.groups}), 3)
        self.assertEqual({group.query_type for group in plan.groups}, {"REGISTERED_AT", "CHANGED_AT"})

    def test_partial_days_preserve_exact_endpoints_and_legacy_inclusive_conversion(self):
        plan = plan_range(
            datetime(2026, 9, 1, 23, 59, tzinfo=KST),
            datetime(2026, 9, 3, 0, 1, tzinfo=KST),
            **self.options,
        )
        self.assertEqual([window.end_exclusive - window.start for window in plan.windows], [
            timedelta(minutes=1), timedelta(days=1), timedelta(minutes=1),
        ])
        self.assertEqual(plan.windows[0].source_window(), {
            "collectionMode": "BACKFILL",
            "windowStart": "2026-09-01T23:59:00+09:00",
            "windowEnd": "2026-09-01T23:59:59+09:00",
            "inqryBgnDt": "202609012359",
            "inqryEndDt": "202609012359",
        })
        self.assertEqual(plan.windows[-1].source_window()["inqryEndDt"], "202609030000")

    def test_same_instants_in_utc_have_identical_plans_and_keys(self):
        plan = self.plan()
        utc_plan = plan_range(
            plan.windows[0].start.astimezone(timezone.utc),
            plan.windows[-1].end_exclusive.astimezone(timezone.utc),
            **self.options,
        )
        self.assertEqual(plan, utc_plan)

    def test_calendar_rollover_and_exact_midnight_do_not_add_an_extra_day(self):
        options = self.options | {"eligible_end_exclusive": datetime(2027, 1, 2, tzinfo=KST)}
        plan = plan_date_range("2026-12-31", "2027-01-01", **options)
        self.assertEqual(len(plan.windows), 2)
        leap = plan_date_range("2024-02-28", "2024-03-01", **self.options)
        self.assertEqual(len(leap.windows), 3)
        self.assertEqual(leap.windows[1].start.day, 29)
        earliest = plan_date_range("0001-01-01", "0001-01-01", **self.options)
        self.assertEqual(earliest.windows[0].source_window()["inqryBgnDt"], "000101010000")

    def test_group_subset_is_exact_and_order_independent(self):
        subset = [SUPPORTED_GROUPS[5], SUPPORTED_GROUPS[0]]
        plan = self.plan(groups=subset)
        self.assertEqual(plan.groups, (SUPPORTED_GROUPS[0], SUPPORTED_GROUPS[5]))
        self.assertEqual(plan, self.plan(groups=list(reversed(subset))))

    def test_retries_keep_keys_and_backend_attempt_changes_only_attempt_descendants(self):
        first = self.plan()
        self.assertEqual(first, self.plan())
        self.assertEqual(first.attempt_key, self.plan(limits=replace(first.limits, batch_size=1)).attempt_key)
        second = self.plan(attempt_id="attempt-2")
        self.assertEqual(first.request_key, second.request_key)
        self.assertNotEqual(first.attempt_key, second.attempt_key)
        self.assertNotEqual(first.windows[0].run_key, second.windows[0].run_key)
        self.assertNotEqual(
            first.page_key(first.windows[0], first.groups[0], 1),
            second.page_key(second.windows[0], second.groups[0], 1),
        )

    def test_keys_distinguish_window_group_page_page_size_and_request(self):
        plan = self.plan()
        keys = {
            plan.page_key(window, group, page)
            for window in plan.windows for group in plan.groups for page in (1, 2)
        }
        self.assertEqual(len(keys), 36)
        self.assertNotEqual(plan.request_key, self.plan(page_size=99).request_key)
        self.assertNotEqual(plan.request_key, self.plan(request_id="another-request").request_key)
        self.assertNotEqual(plan.request_key, self.plan(groups=[SUPPORTED_GROUPS[0]]).request_key)
        self.assertNotEqual(self.plan(request_id="a:b", attempt_id="c").attempt_key,
                            self.plan(request_id="a", attempt_id="b:c").attempt_key)
        self.assertTrue(all(len(key) < 100 for key in keys))

    def test_page_plan_includes_zero_count_evidence_and_every_page(self):
        plan = self.plan()
        for count, pages in ((0, [1]), (1, [1]), (100, [1]), (101, [1, 2]), (1000, list(range(1, 11)))):
            with self.subTest(count=count):
                self.assertEqual(list(plan.page_numbers(count)), pages)
        for count in (1001, 10**100, -1, True, "1", 1.5, None):
            with self.subTest(count=count), self.assertRaises(ValueError):
                plan.page_numbers(count)

    def test_overflow_limits_reject_whole_range_instead_of_truncating(self):
        limits = replace(self.options["limits"], max_windows=2)
        with self.assertRaisesRegex(ValueError, "max_windows"):
            self.plan(limits=limits)
        exact = self.plan(limits=replace(limits, max_windows=3))
        self.assertEqual(len(exact.windows), 3)
        with self.assertRaisesRegex(ValueError, "eligible_end_exclusive"):
            self.plan(eligible_end_exclusive=datetime(2026, 9, 3, 23, 59, tzinfo=KST))
        self.assertEqual(len(self.plan(eligible_end_exclusive=datetime(2026, 9, 4, tzinfo=KST)).windows), 3)

    def test_invalid_and_reversed_dates_are_rejected(self):
        for start, end in (("2026-9-01", "2026-09-03"), ("20260901", "2026-09-03"),
                           ("2026-09-01T01:00:00", "2026-09-03"), ("2026-02-29", "2026-03-01"),
                           ("2026-09-03", "2026-09-01"), (None, "2026-09-03"),
                           ("9999-12-31", "9999-12-31")):
            with self.subTest(start=start, end=end), self.assertRaises(ValueError):
                plan_date_range(start, end, **self.options)

    def test_invalid_empty_nonminute_or_naive_instants_are_rejected(self):
        start = datetime(2026, 9, 1, tzinfo=KST)
        end = datetime(2026, 9, 2, tzinfo=KST)
        for invalid_start, invalid_end in ((start, start), (end, start), (start.replace(tzinfo=None), end),
                                           (start.replace(second=1), end), (start, end.replace(microsecond=1)),
                                           ("2026-09-01", end)):
            with self.subTest(start=invalid_start, end=invalid_end), self.assertRaises(ValueError):
                plan_range(invalid_start, invalid_end, **self.options)
        with self.assertRaises(ValueError):
            self.plan(eligible_end_exclusive=end.replace(second=1))
        with self.assertRaises(ValueError):
            plan_range(datetime(9999, 12, 31, 23, 59, tzinfo=timezone.utc), end, **self.options)

    def test_invalid_limits_and_page_sizes_are_rejected(self):
        for field in ("max_windows", "batch_size", "max_page_size", "max_pages_per_group"):
            for value in (0, -1, True, "2", 1.5):
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    replace(self.options["limits"], **{field: value})
        with self.assertRaises(ValueError):
            replace(self.options["limits"], batch_size=32)
        for value in (0, -1, True, "100", 1000, None):
            with self.subTest(page_size=value), self.assertRaises(ValueError):
                self.plan(page_size=value)

    def test_invalid_duplicate_and_unsupported_groups_are_rejected(self):
        for groups in ([], [SUPPORTED_GROUPS[0]] * 2, [BackfillGroup("UNKNOWN", "REGISTERED_AT")],
                       [BackfillGroup(SUPPORTED_GROUPS[0].source_operation, "OPENING_AT")],
                       ["CONSTRUCTION"], None, "CONSTRUCTION"):
            with self.subTest(groups=groups), self.assertRaises(ValueError):
                self.plan(groups=groups)

    def test_unplanned_groups_windows_and_invalid_pages_cannot_get_keys(self):
        plan = self.plan(groups=[SUPPORTED_GROUPS[0]])
        for page in (0, -1, 11, True, "1"):
            with self.subTest(page=page), self.assertRaises(ValueError):
                plan.page_key(plan.windows[0], plan.groups[0], page)
        with self.assertRaises(ValueError):
            plan.group_key(plan.windows[0], SUPPORTED_GROUPS[1])
        with self.assertRaises(ValueError):
            plan.group_key(self.plan(attempt_id="other").windows[0], plan.groups[0])

    def test_identifiers_are_required_and_do_not_generate_attempts(self):
        for field in ("request_id", "attempt_id"):
            for value in ("", " ", " leading", 0, -1, True, None):
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    self.plan(**{field: value})
        self.assertEqual(self.plan(request_id=85, attempt_id=1), self.plan(request_id="85", attempt_id="1"))


if __name__ == "__main__":
    unittest.main()
