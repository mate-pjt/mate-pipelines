"""원천과 단일 목적지 gateway의 순수 계약을 검사하며 서버는 시작하지 않는다."""

import importlib.util
import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import urlencode

ROOT = Path(__file__).parent / "fixtures" / "range_e2e"


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


source = load("source_server")
gateway = load("backend_gateway")
transport = load("sitecustomize")


class RangeE2eFixtureTests(unittest.TestCase):
    def test_initial_target_routes_are_exact_and_result_cursor_is_bounded(self):
        for phase in ("BASE_AMOUNT", "A_VALUE", "BID_RESULT_SUMMARY"):
            path = "/internal/v1/nara/range-collection/attempts/1/initial-targets/" + phase
            self.assertTrue(gateway.allowed_path("POST", path))
            self.assertFalse(gateway.allowed_path("GET", path))
        for path in ("/internal/v1/nara/collection-runs/1/operations/BID_RESULT/detail-targets",
                     "/internal/v1/nara/bid-result-targets/1/failures",
                     "/internal/v1/nara/bid-notices/base-amount-collection-failures"):
            self.assertTrue(gateway.allowed_path("POST", path))
            self.assertFalse(gateway.allowed_path("GET", path))
        path = "/internal/v1/nara/collection-runs/1/operations/BID_RESULT/unresolved-targets"
        for query in ("limit=1000", "limit=1000&afterTargetId=1", "afterTargetId=1&limit=1000"):
            self.assertTrue(gateway.allowed_path("GET", path + "?" + query))
            self.assertFalse(gateway.allowed_path("POST", path + "?" + query))
        for query in ("limit=999", "limit=1000&afterTargetId=0", "limit=1000&afterTargetId=%31",
                      "limit=1000&limit=1000", "limit=1000&url=localhost"):
            self.assertFalse(gateway.allowed_path("GET", path + "?" + query))
        self.assertFalse(gateway.allowed_path("GET", path))
        self.assertFalse(
            gateway.allowed_path("POST", "/internal/v1/nara/range-collection/attempts/1/initial-targets/PURCHASE_ITEM")
        )

    def test_detail_gateway_exposes_only_bound_construction_steps_and_existing_ingress(self):
        for operation in ("BID_NOTICE_LIST", "LICENSE_LIMIT", "PARTICIPATION_REGION", "BASE_AMOUNT", "BID_RESULT"):
            self.assertTrue(
                gateway.allowed_path("GET", f"/internal/v1/nara/collection-runs/1/operations/{operation}/readiness")
            )
            for suffix in ("completions", "failures"):
                self.assertTrue(
                    gateway.allowed_path(
                        "POST", f"/internal/v1/nara/range-collection/attempts/1/operations/{operation}/{suffix}"
                    )
                )
                self.assertFalse(
                    gateway.allowed_path(
                        "GET", f"/internal/v1/nara/range-collection/attempts/1/operations/{operation}/{suffix}"
                    )
                )
        for path in (
            "bid-notice-license-limits/source-payloads/ingest",
            "bid-notice-participation-regions/source-payloads",
            "bid-notice-base-amounts/source-payloads",
            "bid-result-source-payloads",
        ):
            self.assertTrue(gateway.allowed_path("POST", "/internal/v1/nara/" + path))
            self.assertFalse(gateway.allowed_path("GET", "/internal/v1/nara/" + path))
        for path in ("/internal/v1/nara/range-collection/attempts/1/operations/PURCHASE_ITEM/completions",
                     "/internal/v1/nara/collection-runs/1/operations/LICENSE_LIMIT/complete",
                     "/internal/v1/nara/range-collection/attempts/1/operations/UNKNOWN/failures"):
            self.assertFalse(gateway.allowed_path("POST", path))

    def test_notice_gateway_rejects_missing_duplicate_and_unapproved_query_fields(self):
        route = "/internal/v1/nara/range-collection/attempts/1/notices"
        query = "requestId=1&targetId=2&limit=1000"
        self.assertTrue(gateway.allowed_path("GET", route + "?" + query))
        self.assertTrue(gateway.allowed_path("GET", route + "?" + query + "&afterBidNoticeId=3"))
        for invalid in (query + "&limit=1000", query + "&url=x", query.replace("1000", "20"),
                        query.replace("requestId=1", "requestId=%31"), query + "&afterBidNoticeId=0"):
            self.assertFalse(gateway.allowed_path("GET", route + "?" + invalid))
        self.assertFalse(gateway.allowed_path("POST", route + "?" + query))
        self.assertFalse(gateway.allowed_path("GET", route))

    def test_test_transport_install_preserves_parameters_and_real_response(self):
        response = object()
        original = Mock(return_value=response)
        session_type = SimpleNamespace(request=original)
        fake_requests = SimpleNamespace(sessions=SimpleNamespace(Session=session_type))
        with patch.dict(transport.os.environ, {"MATE_E2E_RESULT_TRANSPORT": "fixed-source-relay"}), \
                patch.dict("sys.modules", {"requests": fake_requests}):
            transport.install()
        params = {"serviceKey": "fixture-only", "bidNtceNo": "TESTNOTICE"}
        session = object()
        actual = session_type.request(session, "get", transport.OFFICIAL_BASE + "/getOpengResultListInfoCnstwk",
            params=params, timeout=10)
        self.assertIs(actual, response)
        original.assert_called_once_with(session, "get", "http://source-fixture:8080/results/getOpengResultListInfoCnstwk",
            params=params, timeout=10)

    def test_test_transport_routes_only_six_exact_official_gets(self):
        self.assertEqual(len(transport.RESULT_OPERATIONS), 6)
        for operation in transport.RESULT_OPERATIONS:
            url = f"{transport.OFFICIAL_BASE}/{operation}"
            self.assertEqual(transport.routed_url("GET", url), f"http://source-fixture:8080/results/{operation}")
            self.assertEqual(transport.routed_url("POST", url), url)
            self.assertEqual(transport.routed_url("GET", url + "?x=1"), url + "?x=1")
        for url in ("https://external.invalid/path", transport.OFFICIAL_BASE + "/unknown",
                    "http://backend-gateway:8080/path", transport.OFFICIAL_BASE.replace("https:", "http:")):
            self.assertEqual(transport.routed_url("GET", url), url)

    def path(self, **overrides):
        values = {"serviceKey": "fixture-only", "inqryDiv": "1", "inqryBgnDt": source.START,
                  "inqryEndDt": source.END, "pageNo": "1", "numOfRows": "100", "type": "json"}
        values.update(overrides)
        return "/construction?" + urlencode(values)

    def setUp(self):
        source.CALLS.clear()
        source.OPERATIONS.clear()

    def test_real_source_response_is_unchanged_and_destination_is_fixed(self):
        with patch.object(source.http.client, "HTTPSConnection") as factory:
            connection = factory.return_value
            response = connection.getresponse.return_value
            response.status = 200
            response.getheader.return_value = "identity"
            response.read1.side_effect = [b'{"actual": true}', b""]
            self.assertEqual(source.fetch_source(source.source_query(self.path()), "test-primary-only"),
                             (200, b'{"actual": true}'))
            factory.assert_called_once_with("apis.data.go.kr", timeout=10)
            method, path = connection.request.call_args.args
            self.assertEqual(method, "GET")
            self.assertTrue(path.startswith(source.SOURCE_PATH + "?"))
            self.assertIn("numOfRows=100&", path)
            self.assertIn("serviceKey=test-primary-only", path)
            self.assertNotIn("fixture-only", path)
            self.assertEqual(source.CALLS, [1])

    def test_real_source_attempt_budget_is_atomic(self):
        def reserve(_):
            try:
                source.reserve_attempt(1)
                return True
            except ValueError:
                return False
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(reserve, range(30)))
        self.assertEqual(sum(results), 20)
        self.assertEqual(len(source.CALLS), 20)
        with patch.object(source.http.client, "HTTPSConnection") as factory:
            with self.assertRaises(ValueError):
                source.fetch_source(source.source_query(self.path()), "test-primary-only")
            factory.assert_not_called()

    def test_real_source_redirect_rejected_without_retry(self):
        with patch.object(source.http.client, "HTTPSConnection") as factory:
            connection = factory.return_value
            connection.getresponse.return_value.status = 302
            with self.assertRaises(ValueError):
                source.fetch_source(source.source_query(self.path()), "test-primary-only")
            self.assertEqual(connection.request.call_count, 1)
            self.assertEqual(source.CALLS, [1])
            connection.close.assert_called_once()

    def test_encoded_primary_key_is_encoded_once_and_reflection_is_rejected(self):
        for reflected in (b"key+/=", b"key%2B%2F%3D", b"key%2b%2f%3d"):
            with patch.object(source.http.client, "HTTPSConnection") as factory:
                connection = factory.return_value
                response = connection.getresponse.return_value
                response.status = 200
                response.getheader.return_value = "identity"
                response.read1.side_effect = [reflected, b""]
                with self.assertRaises(ValueError):
                    source.fetch_source(source.source_query(self.path()), "key%2B%2F%3D")
                path = connection.request.call_args.args[1]
                self.assertIn("serviceKey=key%2B%2F%3D", path)
                self.assertNotIn("%252B", path)

    def test_wrong_source_plan_and_duplicate_parameters_fail_closed(self):
        for overrides in ({"pageNo": "0"}, {"pageNo": "21"}, {"numOfRows": "2"}, {"numOfRows": "10"},
                          {"inqryDiv": "3"}, {"inqryBgnDt": "202609011001"},
                          {"serviceKey": "not-fixture"}, {"type": "xml"}):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                source.source_query(self.path(**overrides))
        for path in (self.path() + "&pageNo=1", "https://external.invalid" + self.path(),
                     self.path().replace("/construction", "/goods"), self.path() + "&extra=1"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                source.source_query(path)

    def test_exact_detail_endpoints_and_frozen_notice_scope(self):
        allowed = source.read_allowed_keys('[["TESTNOTICE","00"]]')
        self.assertEqual(len(source.SOURCE_PATHS), 11)
        for route in source.SOURCE_PATHS:
            if route in {"/construction", "/region"}:
                source.source_query(self.path().replace("/construction", route), allowed)
                continue
            values = {"serviceKey": "fixture-only", "bidNtceNo": "TESTNOTICE", "pageNo": "1",
                "numOfRows": "100", "type": "json"}
            operation = route.rsplit("/", 1)[-1]
            if operation in {
                "getOpengResultListInfoOpengCompt",
                "getOpengResultListInfoFailing",
                "getOpengResultListInfoRebid",
            }:
                values.update(bidNtceOrd="00", bidClsfcNo="1", rbidNo="0")
            else:
                values["inqryDiv"] = (
                    "4" if operation in {"getOpengResultListInfoCnstwk", "getScsbidListSttusCnstwk"} else "2"
                )
                if route == "/license":
                    values["bidNtceOrd"] = "00"
            self.assertEqual(source.source_query(route + "?" + urlencode(values), allowed), values)
            values["bidNtceNo"] = "OUTSIDE"
            with self.assertRaises(ValueError):
                source.source_query(route + "?" + urlencode(values), allowed)

    def test_list_scope_is_rejected_not_rewritten_or_dynamically_expanded(self):
        allowed = {("TESTNOTICE", "00")}
        data = {"response": {"header": {"resultCode": "00"}, "body": {"totalCount": 1,
            "items": [{"bidNtceNo": "TESTNOTICE", "bidNtceOrd": "00"}]}}}
        source.validate_list_scope(json.dumps(data).encode(), allowed)
        data["response"]["body"]["items"][0]["bidNtceNo"] = "OUTSIDE"
        with self.assertRaises(ValueError):
            source.validate_list_scope(json.dumps(data).encode(), allowed)
        self.assertEqual(allowed, {("TESTNOTICE", "00")})
        with self.assertRaises(ValueError):
            source.read_allowed_keys('[]')

    def test_gateway_accepts_only_bound_list_routes_and_fixed_local_destination(self):
        self.assertEqual((gateway.DESTINATION_HOST, gateway.DESTINATION_PORT), ("host.docker.internal", 18180))
        self.assertTrue(gateway.allowed_path("POST", "/internal/v1/nara/source-payloads"))
        self.assertTrue(gateway.allowed_path("GET", "/internal/v1/nara/range-collection/attempts/1/progress"))
        self.assertTrue(gateway.allowed_path("POST", "/internal/v1/nara/range-collection/attempts/1/claim"))
        self.assertTrue(
            gateway.allowed_path("GET", "/internal/v1/nara/collection-runs/1/operations/BID_NOTICE_LIST/readiness")
        )
        for method, path in (("DELETE", "/internal/v1/nara/source-payloads"),
                             ("POST", "/internal/v1/nara/collection-runs/1/operations/BID_NOTICE_LIST/complete"),
                             ("GET", "http://external.invalid/"), ("GET", "//external.invalid/"),
                             ("GET", "/internal/v1/nara/range-collection/attempts/1/progress?url=http://external.invalid")):
            self.assertFalse(gateway.allowed_path(method, path))

    def test_gateway_response_size_bound(self):
        class Connection:
            sock = None
        class Response:
            def __init__(self, size):
                self.remaining = size
            def read1(self, size):
                count = min(size, self.remaining)
                self.remaining -= count
                return b"x" * count
        self.assertEqual(len(gateway.bounded_read(Response(gateway.MAX_BYTES), Connection())), gateway.MAX_BYTES)
        with self.assertRaises(ValueError):
            gateway.bounded_read(Response(gateway.MAX_BYTES + 1), Connection())

    def test_actual_bound_progress_identity_query_is_allowed_without_opening_other_queries(self):
        route = "/internal/v1/nara/range-collection/attempts/1/progress"
        for query in ("requestId=1&targetId=1", "targetId=2&requestId=3"):
            self.assertTrue(gateway.allowed_path("GET", route + "?" + query))
        for query in ("requestId=0&targetId=1", "requestId=01&targetId=1", "requestId=1",
                      "requestId=1&targetId=1&targetId=2", "requestId=1&targetId=1&url=x",
                      "requestId=%31&targetId=1", "requestId=1&targetId=", "requestId=-1&targetId=1"):
            self.assertFalse(gateway.allowed_path("GET", route + "?" + query))
        self.assertFalse(gateway.allowed_path("POST", route + "?requestId=1&targetId=1"))
        self.assertFalse(gateway.allowed_path("GET", "/actuator/health?requestId=1&targetId=1"))
        self.assertFalse(gateway.allowed_path("GET", route + "?requestId=1&targetId=1", "airflow"))

    def test_host_relays_are_fixed_and_do_not_expose_other_dags_or_source_calls(self):
        self.assertEqual(gateway.AirflowGatewayHandler.destination, ("airflow-api-server", 8080))
        self.assertEqual(gateway.SourceGatewayHandler.destination, ("source-fixture", 8080))
        self.assertTrue(gateway.allowed_path("POST", gateway.DAG_PATH + "/dagRuns", "airflow"))
        self.assertTrue(gateway.allowed_path("GET", gateway.DAG_PATH + "/dagRuns/mate_range_attempt_1", "airflow"))
        self.assertTrue(gateway.allowed_path("GET", gateway.DAG_PATH, "airflow"))
        self.assertTrue(gateway.allowed_path("GET", "/api/v2/monitor/health", "airflow"))
        for method, path in (("PATCH", gateway.DAG_PATH), ("GET", "/api/v2/dags"),
                             ("POST", "/api/v2/dags/another/dagRuns"),
                             ("GET", gateway.DAG_PATH + "/dagRuns/manual_run"),
                             ("GET", "http://external.invalid/"),
                             ("GET", gateway.DAG_PATH + "?url=http://external.invalid")):
            self.assertFalse(gateway.allowed_path(method, path, "airflow"))
        for path in ("/health", "/calls"):
            self.assertTrue(gateway.allowed_path("GET", path, "source"))
            self.assertFalse(gateway.allowed_path("POST", path, "source"))
        self.assertFalse(gateway.allowed_path("GET", self.path(), "source"))
        self.assertFalse(gateway.allowed_path("GET", "/health", "unknown"))


if __name__ == "__main__":
    unittest.main()
