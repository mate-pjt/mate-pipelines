"""승인된 공사 등록일 1분과 고정 공고의 상세만 총 20회 읽는 테스트 전용 중계다."""

import http.client
import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from time import monotonic
from urllib.parse import parse_qs, quote, quote_plus, unquote, urlencode, urlsplit

START = "202609011000"
END = "202609011000"
SOURCE_HOST = "apis.data.go.kr"
SOURCE_PATH = "/1230000/ad/BidPublicInfoService/getBidPblancListInfoCnstwk"
SOURCE_PATHS = {
    "/construction": SOURCE_PATH,
    "/license": "/1230000/ad/BidPublicInfoService/getBidPblancListInfoLicenseLimit",
    "/region": "/1230000/ad/BidPublicInfoService/getBidPblancListInfoPrtcptPsblRgn",
    "/base-amount": "/1230000/ad/BidPublicInfoService/getBidPblancListInfoCnstwkBsisAmount",
    "/a-value": "/1230000/ad/BidPublicInfoService/getBidPblancListBidPrceCalclAInfo",
    **{f"/results/{operation}": f"/1230000/as/ScsbidInfoService/{operation}" for operation in (
        "getOpengResultListInfoCnstwk", "getScsbidListSttusCnstwk", "getOpengResultListInfoCnstwkPreparPcDetail",
        "getOpengResultListInfoOpengCompt", "getOpengResultListInfoFailing", "getOpengResultListInfoRebid")},
}
MAX_ATTEMPTS = 20
MAX_BYTES = 8 * 1024 * 1024
TIMEOUT_SECONDS = 10
CALLS = []
OPERATIONS = []
CALL_LOCK = Lock()


def read_allowed_keys(encoded):
    """이미 DB에서 확인한 작은 대상 집합만 사용하고 조회 응답으로 허용 범위를 늘리지 않는다."""
    try:
        values = json.loads(encoded)
        if type(values) is not list or not 1 <= len(values) <= 3:
            raise ValueError()
        keys = set()
        for pair in values:
            if (type(pair) is not list or len(pair) != 2 or any(type(value) is not str for value in pair)
                    or not re.fullmatch(r"[A-Za-z0-9_-]{1,20}", pair[0]) or not re.fullmatch(r"[0-9]{1,3}", pair[1])):
                raise ValueError()
            keys.add(tuple(pair))
        if len(keys) != len(values):
            raise ValueError()
        return keys
    except (ValueError, TypeError):
        raise ValueError("Source notice scope unavailable") from None


def source_query(path, allowed_keys=()):
    """더미 키를 가진 정확한 승인 구간만 허용하며 실제 키는 여기서 다루지 않는다."""
    if len(path.encode("utf-8")) > 2048:
        raise ValueError("Source query too large")
    parsed = urlsplit(path)
    if parsed.scheme or parsed.netloc or parsed.fragment or parsed.path not in SOURCE_PATHS:
        raise ValueError("Source route rejected")
    query = parse_qs(parsed.query, strict_parsing=True, max_num_fields=8)
    route = parsed.path
    expected = {"serviceKey", "pageNo", "numOfRows", "type"}
    window = route in {"/construction", "/region"}
    execution = route.rsplit("/", 1)[-1] in {
        "getOpengResultListInfoOpengCompt", "getOpengResultListInfoFailing", "getOpengResultListInfoRebid"}
    if window:
        expected |= {"inqryDiv", "inqryBgnDt", "inqryEndDt"}
    elif execution:
        expected |= {"bidNtceNo", "bidNtceOrd", "bidClsfcNo", "rbidNo"}
    else:
        expected |= {"inqryDiv", "bidNtceNo"}
        if route == "/license":
            expected.add("bidNtceOrd")
    if set(query) != expected or any(len(values) != 1 for values in query.values()):
        raise ValueError("Source query rejected")
    values = {key: values[0] for key, values in query.items()}
    if (values["serviceKey"] != "fixture-only" or values["numOfRows"] != "100" or values["type"] != "json"
            or not re.fullmatch(r"[1-9]|1[0-9]|20", values["pageNo"])):
        raise ValueError("Source plan rejected")
    if window:
        if values["inqryDiv"] != "1" or values["inqryBgnDt"] != START or values["inqryEndDt"] != END:
            raise ValueError("Source window rejected")
    else:
        if values["bidNtceNo"] not in {key[0] for key in allowed_keys}:
            raise ValueError("Source notice rejected")
        if "bidNtceOrd" in values and (values["bidNtceNo"], values["bidNtceOrd"]) not in allowed_keys:
            raise ValueError("Source notice order rejected")
        if execution:
            if any(not re.fullmatch(r"[0-9]{1,10}", values[name]) for name in ("bidClsfcNo", "rbidNo")):
                raise ValueError("Source execution rejected")
        else:
            query = (
                "4" if route in {"/results/getOpengResultListInfoCnstwk", "/results/getScsbidListSttusCnstwk"} else "2"
            )
            if values["inqryDiv"] != query:
                raise ValueError("Source query kind rejected")
    return values


def reserve_attempt(page, operation="getBidPblancListInfoCnstwk"):
    """동시 요청도 실제 연결 전에 하나의 20회 예산을 소비하며 재시도하지 않는다."""
    with CALL_LOCK:
        if len(CALLS) >= MAX_ATTEMPTS:
            raise ValueError("Source attempt limit reached")
        CALLS.append(page)
        OPERATIONS.append({"operation": operation, "pageNo": page})


def validate_list_scope(data, allowed_keys):
    """실제 목록의 다른 공고를 제거하거나 허용 집합에 추가하지 않고 응답 전체를 거절한다."""
    try:
        response = json.loads(data)["response"]
        if str(response["header"]["resultCode"]) not in {"00", "0"}:
            return
        body = response["body"]
        total = body["totalCount"]
        if isinstance(total, str) and total.isdigit():
            total = int(total)
        if type(total) is not int or not 0 <= total <= len(allowed_keys):
            raise ValueError()
        items = body.get("items")
        if isinstance(items, dict):
            items = items.get("item", [])
        if items in (None, "") and total == 0:
            items = []
        if type(items) is not list:
            raise ValueError()
        if any((item["bidNtceNo"], item["bidNtceOrd"]) not in allowed_keys for item in items):
            raise ValueError()
    except (ValueError, TypeError, KeyError):
        raise ValueError("Source list outside approved notice scope") from None


def fetch_source(values, primary_key, *, endpoint=SOURCE_PATH, allowed_keys=()):
    """고정 HTTPS 원천의 비압축 응답을 변경 없이 반환하며 키·오류 URL은 출력하지 않는다."""
    if not primary_key or primary_key.strip() != primary_key:
        raise ValueError("Primary source key is unavailable")
    if endpoint not in SOURCE_PATHS.values():
        raise ValueError("Source endpoint rejected")
    decoded_key = unquote(primary_key)
    reserve_attempt(int(values["pageNo"]), endpoint.rsplit("/", 1)[-1])
    query = {**values, "serviceKey": decoded_key}
    connection = http.client.HTTPSConnection(SOURCE_HOST, timeout=TIMEOUT_SECONDS)
    deadline = monotonic() + TIMEOUT_SECONDS
    try:
        connection.request("GET", endpoint + "?" + urlencode(query), headers={"Accept-Encoding": "identity"})
        response = connection.getresponse()
        if 300 <= response.status < 400 or response.getheader("Content-Encoding", "identity") != "identity":
            raise ValueError("Source redirect or encoding rejected")
        data = bytearray()
        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("Source deadline exceeded")
            if connection.sock is not None:
                connection.sock.settimeout(remaining)
            chunk = response.read1(min(65536, MAX_BYTES + 1 - len(data)))
            if not chunk:
                forms = {primary_key, decoded_key, quote(decoded_key, safe=""), quote_plus(decoded_key)}
                if any(value.encode("utf-8").lower() in bytes(data).lower() for value in forms):
                    raise ValueError("Source credential reflection rejected")
                if endpoint == SOURCE_PATH and allowed_keys and response.status == 200:
                    validate_list_scope(data, allowed_keys)
                return response.status, bytes(data)
            data.extend(chunk)
            if len(data) > MAX_BYTES:
                raise ValueError("Source response too large")
    finally:
        connection.close()


class FixtureHandler(BaseHTTPRequestHandler):
    """health·calls는 외부 호출 없이 안전한 메타데이터만 반환하며 접근 로그를 남기지 않는다."""

    def log_message(self, *_args):
        pass

    def do_GET(self):
        if self.path == "/health":
            try:
                read_allowed_keys(os.environ.get("MATE_E2E_ALLOWED_NOTICE_KEYS", ""))
                configured = bool(os.environ.get("MATE_E2E_NARA_PRIMARY_KEY"))
            except ValueError:
                configured = False
            status, body = (200 if configured else 503), {"ok": configured, "mode": "bounded-real-source"}
        elif self.path == "/calls":
            with CALL_LOCK:
                status, body = (
                    200,
                    {"pages": list(CALLS), "calls": list(OPERATIONS), "attempts": len(CALLS), "limit": MAX_ATTEMPTS},
                )
        else:
            try:
                allowed_keys = read_allowed_keys(os.environ.get("MATE_E2E_ALLOWED_NOTICE_KEYS", ""))
                values = source_query(self.path, allowed_keys)
            except ValueError:
                status, body = 400, {"error": "SOURCE_QUERY_REJECTED"}
            else:
                try:
                    status, body = fetch_source(values, os.environ.get("MATE_E2E_NARA_PRIMARY_KEY", ""),
                        endpoint=SOURCE_PATHS[urlsplit(self.path).path], allowed_keys=allowed_keys)
                except (OSError, ValueError, http.client.HTTPException):
                    status, body = 502, {"error": "BOUNDED_SOURCE_REQUEST_FAILED"}
        encoded = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), FixtureHandler).serve_forever()  # noqa: S104 - 컨테이너 안 e2e 픽스처 서버
