import unittest

import pendulum

from mate_pipelines.nara.keys import (
    build_industry_master_request_key,
    build_license_limit_request_key,
    build_license_limit_window_request_key,
    build_request_key,
)
from mate_pipelines.nara.window import build_daily_windows, build_incremental_window


class NaraWindowTests(unittest.TestCase):
    def test_build_daily_windows_returns_inclusive_kst_day_windows(self):
        windows = build_daily_windows("2026-06-15", "2026-06-16")

        self.assertEqual(len(windows), 2)
        self.assertEqual(windows[0]["collectionMode"], "BACKFILL")
        self.assertEqual(windows[0]["inqryBgnDt"], "202606150000")
        self.assertEqual(windows[0]["inqryEndDt"], "202606152359")
        self.assertEqual(windows[1]["inqryBgnDt"], "202606160000")
        self.assertEqual(windows[1]["inqryEndDt"], "202606162359")

    def test_build_daily_windows_returns_empty_list_for_reversed_range(self):
        self.assertEqual(build_daily_windows("2026-06-16", "2026-06-15"), [])

    def test_build_incremental_window_uses_logical_date_and_overlap(self):
        logical_date = pendulum.datetime(2026, 6, 16, 10, 30, 0, tz="Asia/Seoul")

        query_window = build_incremental_window(
            logical_date=logical_date,
            window_minutes=30,
            overlap_minutes=5,
        )

        self.assertEqual(query_window["collectionMode"], "INCREMENTAL")
        self.assertEqual(query_window["inqryBgnDt"], "202606160955")
        self.assertEqual(query_window["inqryEndDt"], "202606161029")
        self.assertEqual(query_window["windowStart"], "2026-06-16T09:55:00+09:00")
        self.assertEqual(query_window["windowEnd"], "2026-06-16T10:29:59+09:00")


class RequestKeyTests(unittest.TestCase):
    def test_build_request_key_is_stable_for_same_inputs(self):
        first_key = build_request_key(
            operation="GET_BID_PBLANC_LIST_INFO_CNSTWK",
            inqry_div="1",
            inqry_bgn_dt="202606160000",
            inqry_end_dt="202606162359",
            page_no=1,
            num_of_rows=100,
        )
        second_key = build_request_key(
            operation="GET_BID_PBLANC_LIST_INFO_CNSTWK",
            inqry_div="1",
            inqry_bgn_dt="202606160000",
            inqry_end_dt="202606162359",
            page_no=1,
            num_of_rows=100,
        )

        self.assertEqual(first_key, second_key)
        self.assertEqual(
            first_key,
            "NARA:GET_BID_PBLANC_LIST_INFO_CNSTWK:"
            "div=1:from=202606160000:to=202606162359:page=1:rows=100",
        )

    def test_build_request_key_changes_for_distinct_logical_requests(self):
        base_key = build_request_key(
            operation="GET_BID_PBLANC_LIST_INFO_CNSTWK",
            inqry_div="1",
            inqry_bgn_dt="202606160000",
            inqry_end_dt="202606162359",
            page_no=1,
            num_of_rows=100,
        )
        changed_page_key = build_request_key(
            operation="GET_BID_PBLANC_LIST_INFO_CNSTWK",
            inqry_div="1",
            inqry_bgn_dt="202606160000",
            inqry_end_dt="202606162359",
            page_no=2,
            num_of_rows=100,
        )
        changed_div_key = build_request_key(
            operation="GET_BID_PBLANC_LIST_INFO_CNSTWK",
            inqry_div="3",
            inqry_bgn_dt="202606160000",
            inqry_end_dt="202606162359",
            page_no=1,
            num_of_rows=100,
        )

        self.assertNotEqual(base_key, changed_page_key)
        self.assertNotEqual(base_key, changed_div_key)

    def test_build_industry_master_request_key_is_stable_and_compacts_snapshot_date(self):
        first_key = build_industry_master_request_key(
            operation="getIndstrytyBaseLawrgltInfoList",
            snapshot_date="2026-07-04",
            page_no=1,
            num_of_rows=999,
        )
        second_key = build_industry_master_request_key(
            operation="getIndstrytyBaseLawrgltInfoList",
            snapshot_date="20260704",
            page_no=1,
            num_of_rows=999,
        )

        self.assertEqual(first_key, second_key)
        self.assertEqual(
            first_key,
            "NARA:getIndstrytyBaseLawrgltInfoList:snapshot=20260704:page=1:rows=999",
        )

    def test_build_license_limit_request_key_is_stable_for_notice_and_page(self):
        first_key = build_license_limit_request_key(
            operation="getBidPblancListInfoLicenseLimit",
            bid_ntce_no="R25BK00937461",
            bid_ntce_ord="000",
            page_no=1,
            num_of_rows=100,
        )
        second_key = build_license_limit_request_key(
            operation="getBidPblancListInfoLicenseLimit",
            bid_ntce_no="R25BK00937461",
            bid_ntce_ord="000",
            page_no=1,
            num_of_rows=100,
        )
        next_page_key = build_license_limit_request_key(
            operation="getBidPblancListInfoLicenseLimit",
            bid_ntce_no="R25BK00937461",
            bid_ntce_ord="000",
            page_no=2,
            num_of_rows=100,
        )

        self.assertEqual(first_key, second_key)
        self.assertNotEqual(first_key, next_page_key)
        self.assertEqual(
            first_key,
            "NARA:getBidPblancListInfoLicenseLimit:"
            "bidNtceNo=R25BK00937461:bidNtceOrd=000:page=1:rows=100",
        )

    def test_build_license_limit_window_request_key_uses_window_scope(self):
        key = build_license_limit_window_request_key(
            operation="getBidPblancListInfoLicenseLimit",
            inqry_bgn_dt="202607080300",
            inqry_end_dt="202607080329",
            page_no=1,
            num_of_rows=100,
        )

        self.assertEqual(
            key,
            "NARA:getBidPblancListInfoLicenseLimit:"
            "scope=WINDOW:from=202607080300:to=202607080329:page=1:rows=100",
        )


if __name__ == "__main__":
    unittest.main()


class IndustrySyncKeyTests(unittest.TestCase):
    def test_actual_identity_is_stable_unambiguous_and_bounded(self):
        from mate_pipelines.nara.keys import build_industry_producer_run_key as key
        self.assertEqual(key("dag", "manual__2026-10-07T01"), key("dag", "manual__2026-10-07T01"))
        self.assertNotEqual(key("dag", "manual__2026-10-07T01"), key("dag", "manual__2026-10-07T02"))
        self.assertNotEqual(key("a:b", "c"), key("a", "b:c"))
        self.assertLessEqual(len(key("업종" * 500, "run" * 500)), 200)
        for bad in (None, "", " ", 1):
            with self.assertRaises(ValueError):
                key("dag", bad)

    def test_page_key_is_run_scoped(self):
        from mate_pipelines.nara.keys import build_industry_sync_page_key as key
        self.assertEqual(key(12, 1), "NARA:getIndstrytyBaseLawrgltInfoList:syncRunId=12:page=1")
        self.assertNotEqual(key(12, 1), key(13, 1))
        for bad in (True, 0, -1, "1"):
            with self.assertRaises(ValueError):
                key(bad, 1)
