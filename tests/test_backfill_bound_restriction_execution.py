import unittest
from dataclasses import replace
from unittest.mock import Mock, patch

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_restriction_execution import (
    RegionChangedScopeUnsupported,
    collect_bound_restrictions,
)

from tests import test_backfill_bound_detail_pages as fixtures


class BoundRestrictionExecutionTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundRestrictionPageTests()
        fixture.setUp()
        self.runtime = fixture.runtime
        groups = tuple(group for group in fixture.context.plan.groups if group.query_type == "REGISTERED_AT")
        self.context = replace(fixture.context, plan=replace(fixture.context.plan, groups=groups, page_size=10))
        self.notices = [{"bidNoticeId": 1, "bidNtceNo": "notice", "bidNtceOrd": "00", "businessType": "CONSTRUCTION"}]
        self.guard = Mock()

    def collect(self, operation, **kwargs):
        return collect_bound_restrictions(context=kwargs.pop("context", self.context), runtime=self.runtime,
            operation=operation, notices=kwargs.pop("notices", self.notices), assert_claim_active=self.guard,
            collect_with_retry=lambda call: call(), **kwargs)

    def test_license_uses_frozen_notice_and_all_three_pages(self):
        with patch("mate_pipelines.backfill.bound_restriction_execution.sync_bound_restriction_page",
                   side_effect=[{"pageNo": page, "totalCount": 28} for page in (1, 2, 3)]) as sync:
            self.assertEqual(self.collect("LICENSE_LIMIT"), {"pageCount": 3, "totalCount": 28})
        plans = [call.kwargs["collection_plan"] for call in sync.call_args_list]
        self.assertEqual([plan["pageNo"] for plan in plans], [1, 2, 3])
        self.assertTrue(all(plan["requestScope"] == "BID_NOTICE" and plan["bidNtceNo"] == "notice" for plan in plans))
        self.assertEqual(self.guard.call_count, 3)

    def test_region_uses_one_unified_window_and_no_extra_business_calls(self):
        with patch("mate_pipelines.backfill.bound_restriction_execution.sync_bound_restriction_page",
                   return_value={"pageNo": 1, "totalCount": 0}) as sync:
            self.assertEqual(self.collect("PARTICIPATION_REGION"), {"pageCount": 1, "totalCount": 0})
        sync.assert_called_once()
        self.assertEqual(sync.call_args.kwargs["collection_plan"], {"requestScope": "WINDOW",
            "queryWindow": self.context.window.source_window(), "inqryDiv": "1", "pageNo": 1, "numOfRows": 10})

    def test_changed_region_and_empty_frozen_list_do_not_call_source(self):
        changed = replace(self.context, plan=replace(self.context.plan,
            groups=tuple(replace(group, query_type="CHANGED_AT") for group in self.context.plan.groups)))
        with patch("mate_pipelines.backfill.bound_restriction_execution.sync_bound_restriction_page") as sync:
            with self.assertRaises(RegionChangedScopeUnsupported):
                self.collect("PARTICIPATION_REGION", context=changed)
            self.assertEqual(self.collect("LICENSE_LIMIT", notices=[]), {"pageCount": 0, "totalCount": 0})
            sync.assert_not_called()

    def test_delivery_failure_and_total_drift_never_become_normal_empty(self):
        with patch("mate_pipelines.backfill.bound_restriction_execution.sync_bound_restriction_page",
                   side_effect=BackendCollectionRunError("delivery unknown")) as sync:
            with self.assertRaises(BackendCollectionRunError):
                self.collect("LICENSE_LIMIT")
            sync.assert_called_once()
        with patch("mate_pipelines.backfill.bound_restriction_execution.sync_bound_restriction_page",
                   side_effect=[{"pageNo": 1, "totalCount": 11}, {"pageNo": 2, "totalCount": 10}]):
            with self.assertRaises(BackendCollectionRunError):
                self.collect("LICENSE_LIMIT")
