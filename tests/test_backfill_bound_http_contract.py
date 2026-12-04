"""Java 격리 DB 테스트가 명시적으로 실행하는 localhost 생산 HTTP client probe다."""

import json
import os
import sys
import unittest
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta
from unittest.mock import patch
from urllib.parse import urlsplit

from mate_pipelines.backend.client import BackendRemoteError, post_source_payload_to_backend
from mate_pipelines.backfill import bound_client
from mate_pipelines.backfill.bound_bootstrap import bound_identity, claim_expectation
from mate_pipelines.backfill.bound_terminal import build_report, progress_result, readiness_report
from mate_pipelines.backfill.planning import KST

PHASES = {"claim", "renew", "ingest", "finish", "reject"}


def check(condition):
    if not condition:
        raise ValueError("HTTP contract assertion failed")


def parse_input(raw):
    check(len(raw) <= 16 * 1024)
    value = json.loads(raw)
    check(
        type(value) is dict
        and set(value) == {"protocolVersion", "phase", "baseUrl", "authToken", "identity", "dagRunId"}
    )
    check(type(value["protocolVersion"]) is int and value["protocolVersion"] == 1)
    check(value["phase"] in PHASES)
    url = urlsplit(value["baseUrl"])
    check(url.scheme == "http" and url.hostname == "127.0.0.1" and url.port is not None and 1 <= url.port <= 65535)
    check(url.netloc == f"127.0.0.1:{url.port}" and not url.path and not url.query and not url.fragment)
    check(type(value["authToken"]) is str and 1 <= len(value["authToken"]) <= 256)
    check(bound_identity(value["identity"], value["dagRunId"]) == value["identity"])
    return value


def source_body(context, progress):
    """서버 계획에서만 파라미터를 만들며 원천 HTTP 없이 합성 빈 페이지를 전달한다."""
    plan = progress["coveragePlan"]
    check(len(plan["expectedGroups"]) == 1)
    group = plan["expectedGroups"][0]
    check(group["queryType"] == "REGISTERED_AT")
    start = datetime.fromisoformat(plan["windowStart"]).astimezone(KST)
    end = datetime.fromisoformat(plan["windowEndExclusive"]).astimezone(KST) - timedelta(minutes=1)
    return {
        "source": "NARA",
        "operation": group["sourceOperation"],
        "collectionMode": "BACKFILL",
        "requestKey": f"mat85-http-contract:{context.attempt_id}:page1",
        "requestParams": {
            "inqryDiv": "1",
            "inqryBgnDt": start.strftime("%Y%m%d%H%M"),
            "inqryEndDt": end.strftime("%Y%m%d%H%M"),
            "pageNo": 1,
            "numOfRows": plan["pageSize"],
        },
        "payloadJson": {"response": {"header": {"resultCode": "03"}}},
        "fetchedAt": progress["asOf"],
        "collectionRunId": context.claim.run_id,
        "collectionOperation": "BID_NOTICE_LIST",
        "rangeOwnership": {
            "attemptId": context.attempt_id,
            "claimKey": context.claim_key(),
            "generation": context.claim.generation,
        },
    }


def rejected(call, status, code=None):
    """실제 요청을 그대로 보내고 오류 본문은 제한 안에서 code만 검산하며 출력하지 않는다."""
    import requests
    original = requests.post
    observed = []

    def observe(*args, **kwargs):
        response = original(*args, **kwargs)
        if code is not None:
            try:
                raw = bytearray()
                for chunk in response.iter_content(chunk_size=4096):
                    raw.extend(chunk)
                    check(len(raw) <= 64 * 1024)
                body = json.loads(raw)
                observed.append(body.get("code"))
            except Exception:
                response.close()
                raise ValueError("Rejection observation failed") from None
        return response

    with patch.object(requests, "post", side_effect=observe):
        try:
            call()
        except BackendRemoteError as error:
            check(error.http_status == status)
        else:
            check(False)
    if code is not None:
        check(observed == [code])


def execute(value):
    """한 단계만 수행하며 모든 성공 응답은 실제 생산 parser를 통과시킨다."""
    base, token, phase = value["baseUrl"], value["authToken"], value["phase"]
    context, progress = bound_client.fetch_bootstrap_progress(base, identity=value["identity"],
        dag_run_id=value["dagRunId"], timeout_seconds=10, auth_token=token)
    if progress["claim"] is not None:
        context = replace(context, claim=claim_expectation(progress))
    options = {"context": context, "timeout_seconds": 10, "auth_token": token}
    if phase == "claim":
        check(progress["attemptStatus"] == "PREPARED" and context.claim is None)
        first = bound_client.claim_attempt(base, **options)
        context = replace(context, claim=claim_expectation(first))
        options["context"] = context
        replay = bound_client.claim_attempt(base, **options)
        check(first["claim"] == replay["claim"] and first["runId"] == replay["runId"])
        progress = bound_client.fetch_attempt_progress(base, **options)
        check(progress["currentValidity"] == "VALID")
        facts = {"claimReplayEqual": True, "currentValidity": "VALID"}
    elif phase == "renew":
        sequence = progress["lease"]["nextRenewalSequence"]
        response = bound_client.renew_attempt_lease(base, renewal_sequence=sequence, **options)
        check(response["replay"] is False)
        progress = bound_client.fetch_attempt_progress(base, **options)
        check(progress["lease"]["lastRenewalSequence"] == sequence and progress["currentValidity"] == "VALID")
        facts = {"renewalSequence": sequence, "renewalReplay": False, "currentValidity": "VALID"}
    elif phase == "ingest":
        body = source_body(context, progress)
        first = post_source_payload_to_backend(
            f"{base}/internal/v1/nara/source-payloads", body, timeout_seconds=10, auth_token=token
        )
        duplicate = post_source_payload_to_backend(
            f"{base}/internal/v1/nara/source-payloads", body, timeout_seconds=10, auth_token=token
        )
        check(first["duplicate"] is False and duplicate["duplicate"] is True and first["id"] == duplicate["id"])
        progress = bound_client.fetch_attempt_progress(base, **options)
        count = sum(len(group["pages"]) for group in progress["acceptedPageSnapshot"]["groups"])
        check(count == 1)
        facts = {"accepted": True, "duplicate": True, "acceptedPageCount": count}
    elif phase == "finish":
        ready = bound_client.fetch_bound_readiness(base, **options)
        report = readiness_report(ready, progress, context)
        check(report is not None and report == build_report(context, succeeded=True))
        first = bound_client.post_attempt_terminal(base, report=report, **options)
        replay = bound_client.post_attempt_terminal(base, report=report, **options)
        check(first["replay"] is False and replay["replay"] is True)
        check({k: v for k, v in first.items() if k != "replay"} == {k: v for k, v in replay.items() if k != "replay"})
        progress = bound_client.fetch_attempt_progress(base, **options)
        result = progress_result(progress, context)
        check(result is not None and result["collectionSucceeded"] is True)
        facts = {
            "readinessStatus": ready["coverage"]["status"],
            "targetStatus": "SUCCEEDED",
            "terminalReplay": True,
            "terminalAcknowledged": True,
        }
    else:
        rejected(
            lambda: bound_client.fetch_attempt_progress(
                base, **{**options, "auth_token": "intentionally-invalid-fixture-token"}
            ),
            401,
        )
        wrong = replace(context, logical_task_id="different-contract-owner")
        rejected(lambda: bound_client.claim_attempt(base, **{**options, "context": wrong}), 409, "NRC011")
        body = source_body(context, progress)
        body["rangeOwnership"]["claimKey"] = wrong.claim_key()
        rejected(
            lambda: post_source_payload_to_backend(
                f"{base}/internal/v1/nara/source-payloads", body, timeout_seconds=10, auth_token=token
            ),
            409,
            "NRC015",
        )
        facts = {
            "authStatus": 401,
            "claimStatus": 409,
            "claimCode": "NRC011",
            "ownerStatus": 409,
            "ownerCode": "NRC015",
        }
    return {"version": 1, "phase": phase, "ok": True, "ids": value["identity"],
        "runId": context.claim.run_id, "generation": context.claim.generation, "facts": facts}


@contextmanager
def isolated_local_http(base_url):
    """요청 준비 전 환경 인증·proxy를 차단하고 redirect도 같은 loopback origin으로 제한한다."""
    import requests
    original_init = requests.sessions.Session.__init__
    original_send = requests.sessions.Session.send

    def isolated_init(session, *args, **kwargs):
        original_init(session, *args, **kwargs)
        session.trust_env = False

    def local_send(session, request, **kwargs):
        url = urlsplit(request.url)
        check(f"{url.scheme}://{url.netloc}" == base_url)
        check(session.trust_env is False and not kwargs.get("proxies"))
        return original_send(session, request, **kwargs)

    with (
        patch.object(requests.sessions.Session, "__init__", isolated_init),
        patch.object(requests.sessions.Session, "send", local_send),
    ):
        yield


def main():
    """Java가 stdin으로 호출할 때만 실행하며 실패 정보에 본문이나 토큰을 포함하지 않는다."""
    try:
        value = parse_input(sys.stdin.buffer.read(16 * 1024 + 1))
        with isolated_local_http(value["baseUrl"]):
            result = execute(value)
        encoded = json.dumps(result, separators=(",", ":"))
        check(len(encoded.encode()) < 64 * 1024)
        print(encoded)
        return 0
    except Exception:
        print('{"version":1,"ok":false,"error":"LOCAL_HTTP_CONTRACT_FAILED"}')
        return 1


class BoundHttpProbeProtocolTests(unittest.TestCase):
    def valid(self):
        return {"protocolVersion": 1, "phase": "claim", "baseUrl": "http://127.0.0.1:12345",
            "authToken": "synthetic", "identity": {"requestId": "1", "targetId": "2", "attemptId": "3"},
            "dagRunId": "mate_range_attempt_3"}

    def test_local_protocol_is_pure(self):
        value = self.valid()
        with patch.object(bound_client, "fetch_bootstrap_progress") as get:
            self.assertEqual(parse_input(json.dumps(value).encode()), value)
            get.assert_not_called()

    def test_nonlocal_and_ambiguous_protocol_is_rejected(self):
        for url in ("https://127.0.0.1:1", "http://localhost:1", "http://127.0.0.1:1/path", "http://user@127.0.0.1:1", "http://127.0.0.1:1?x=1"):
            value = self.valid()
            value["baseUrl"] = url
            with self.subTest(url=url), self.assertRaises(ValueError):
                parse_input(json.dumps(value).encode())
        with self.assertRaises(ValueError):
            parse_input(b" " * (16 * 1024 + 1))

    def test_synthetic_ingress_uses_actual_wire_field_and_server_owner(self):
        from tests.test_backfill_bound_bootstrap import bound_fixture
        context, progress, _ = bound_fixture()
        progress["coveragePlan"]["expectedGroups"] = [
            {"sourceOperation": "GET_BID_PBLANC_LIST_INFO_CNSTWK", "queryType": "REGISTERED_AT"}]
        body = source_body(context, progress)
        self.assertEqual(body["collectionOperation"], "BID_NOTICE_LIST")
        self.assertNotIn("collectionRunOperation", body)
        self.assertEqual(body["collectionRunId"], context.claim.run_id)
        self.assertEqual(body["rangeOwnership"], {"attemptId": context.attempt_id,
            "claimKey": context.claim_key(), "generation": context.claim.generation})

    def test_proxy_and_netrc_environment_cannot_escape_local_transport(self):
        import requests
        response = requests.Response()
        response.status_code = 200
        response._content = b"{}"
        base = "http://127.0.0.1:12345"
        environment = {"HTTP_PROXY": "http://external.invalid:8080", "HTTPS_PROXY": "http://external.invalid:8080",
            "ALL_PROXY": "http://external.invalid:8080", "NO_PROXY": "", "NETRC": "/must-not-be-read"}
        with (
            patch.dict(os.environ, environment, clear=True),
            isolated_local_http(base),
            patch("requests.sessions.get_netrc_auth", side_effect=AssertionError("netrc must not be read")) as netrc,
            patch("requests.adapters.HTTPAdapter.send", return_value=response) as adapter,
        ):
            requests.get(f"{base}/synthetic", timeout=10)
            request = adapter.call_args.args[0]
            self.assertEqual(request.url, f"{base}/synthetic")
            self.assertNotIn("Authorization", request.headers)
            self.assertEqual(adapter.call_args.kwargs["proxies"], {})
            with self.assertRaises(ValueError):
                requests.get("http://external.invalid/synthetic", timeout=10)
            adapter.assert_called_once()
            netrc.assert_not_called()


if __name__ == "__main__":
    sys.exit(main())
