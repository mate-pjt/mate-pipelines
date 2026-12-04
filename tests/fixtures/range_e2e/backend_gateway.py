"""격리 Airflow 요청을 승인된 로컬 Backend의 제한된 경로로만 전달한다."""

import http.client
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from time import monotonic
from urllib.parse import urlsplit

DESTINATION_HOST = "host.docker.internal"
DESTINATION_PORT = 18180
TIMEOUT_SECONDS = 10
MAX_BYTES = 8 * 1024 * 1024
DAG_PATH = "/api/v2/dags/nara_bid_backfill_sync"
DETAIL_OPERATIONS = "(?:BID_NOTICE_LIST|LICENSE_LIMIT|PARTICIPATION_REGION|BASE_AMOUNT|BID_RESULT)"


def notice_query(query):
    """동결 공고 cursor 조회의 숫자 identity와 고정 limit만 받아 query 확장을 막는다."""
    fields = query.split("&")
    values = {}
    for field in fields:
        if field.count("=") != 1:
            return False
        name, value = field.split("=", 1)
        if name in values or not re.fullmatch(r"[1-9][0-9]*", value):
            return False
        values[name] = value
    return set(values) in ({"requestId", "targetId", "limit"},
        {"requestId", "targetId", "limit", "afterBidNoticeId"}) and values["limit"] == "1000"


def allowed_path(method, path, surface="backend"):
    """절대 URL·query·임의 경로를 거절해 이 서버가 범용 proxy가 되지 않게 한다."""
    if len(path) > 2048:
        return False
    parsed = urlsplit(path)
    if parsed.scheme or parsed.netloc or parsed.fragment:
        return False
    if parsed.query:
        if (
            surface == "backend"
            and method == "GET"
            and path == parsed.path + "?" + parsed.query
            and re.fullmatch(
                r"/internal/v1/nara/collection-runs/[1-9][0-9]*/operations/BID_RESULT/unresolved-targets", parsed.path
            )
        ):
            return bool(
                re.fullmatch(
                    r"limit=1000(?:&afterTargetId=[1-9][0-9]*)?|afterTargetId=[1-9][0-9]*&limit=1000", parsed.query
                )
            )
        if (surface == "backend" and method == "GET" and path == parsed.path + "?" + parsed.query
                and re.fullmatch(r"/internal/v1/nara/range-collection/attempts/[1-9][0-9]*/notices", parsed.path)):
            return notice_query(parsed.query)
        # 실제 bound client의 두 소유 identity만 허용하고 query를 목적지 선택에 사용하지 않는다.
        return bool(
            surface == "backend"
            and method == "GET"
            and path == parsed.path + "?" + parsed.query
            and re.fullmatch(r"/internal/v1/nara/range-collection/attempts/[1-9][0-9]*/progress", parsed.path)
            and re.fullmatch(
                r"requestId=[1-9][0-9]*&targetId=[1-9][0-9]*|targetId=[1-9][0-9]*&requestId=[1-9][0-9]*", parsed.query
            )
        )
    if parsed.path != path:
        return False
    if surface == "source":
        return method == "GET" and path in ("/health", "/calls")
    if surface == "airflow":
        if method == "POST":
            return path == DAG_PATH + "/dagRuns"
        return method == "GET" and bool(
            path in (DAG_PATH, "/api/v2/monitor/health")
            or re.fullmatch(re.escape(DAG_PATH) + r"/dagRuns/mate_range_attempt_[1-9][0-9]*", path)
        )
    if surface != "backend":
        return False
    if method == "GET":
        return bool(
            re.fullmatch(r"/internal/v1/nara/range-collection/attempts/[1-9][0-9]*/progress", path)
            or re.fullmatch(
                r"/internal/v1/nara/collection-runs/[1-9][0-9]*/operations/" + DETAIL_OPERATIONS + "/readiness", path
            )
            or path == "/actuator/health"
        )
    return method == "POST" and bool(
        path
        in {
            "/internal/v1/nara/source-payloads",
            "/internal/v1/nara/bid-notice-license-limits/source-payloads/ingest",
            "/internal/v1/nara/bid-notice-participation-regions/source-payloads",
            "/internal/v1/nara/bid-notice-base-amounts/source-payloads",
            "/internal/v1/nara/bid-result-source-payloads",
            "/internal/v1/nara/bid-notices/base-amount-collection-failures",
        }
        or re.fullmatch(r"/internal/v1/nara/bid-result-targets/[1-9][0-9]*/failures", path)
        or re.fullmatch(r"/internal/v1/nara/collection-runs/[1-9][0-9]*/operations/BID_RESULT/detail-targets", path)
        or re.fullmatch(
            r"/internal/v1/nara/range-collection/attempts/[1-9][0-9]*/initial-targets/(?:BASE_AMOUNT|A_VALUE|BID_RESULT_SUMMARY)",
            path,
        )
        or re.fullmatch(
            r"/internal/v1/nara/range-collection/attempts/[1-9][0-9]*/(?:claim|lease-renewals|terminal)", path
        )
        or re.fullmatch(
            r"/internal/v1/nara/range-collection/attempts/[1-9][0-9]*/operations/"
            + DETAIL_OPERATIONS
            + r"/(?:completions|failures)",
            path,
        )
    )


def bounded_read(response, connection):
    """압축하지 않은 Backend 응답을 8MiB와 남은 읽기 시간 안에서만 보관한다."""
    deadline = monotonic() + TIMEOUT_SECONDS
    chunks = bytearray()
    while True:
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("Gateway response deadline")
        if connection.sock is not None:
            connection.sock.settimeout(remaining)
        chunk = response.read1(min(65536, MAX_BYTES + 1 - len(chunks)))
        if not chunk:
            return bytes(chunks)
        chunks.extend(chunk)
        if len(chunks) > MAX_BYTES:
            raise ValueError("Gateway response too large")


class GatewayHandler(BaseHTTPRequestHandler):
    """인증 header는 전달만 하며 오류와 접근 로그에 요청 값을 출력하지 않는다."""

    surface = "backend"
    destination = (DESTINATION_HOST, DESTINATION_PORT)

    def log_message(self, *_args):
        pass

    def do_GET(self):
        self.forward()

    def do_POST(self):
        self.forward()

    def forward(self):
        if not allowed_path(self.command, self.path, self.surface):
            self.reject(400)
            return
        lengths = self.headers.get_all("Content-Length", [])
        if (
            self.headers.get("Transfer-Encoding")
            or len(lengths) > 1
            or len(self.headers.get_all("Authorization", [])) > 1
        ):
            self.reject(400)
            return
        raw_length = lengths[0] if lengths else "0"
        if not re.fullmatch(r"0|[1-9][0-9]{0,7}", raw_length) or int(raw_length) > MAX_BYTES:
            self.reject(413)
            return
        connection = http.client.HTTPConnection(*self.destination, timeout=TIMEOUT_SECONDS)
        try:
            self.connection.settimeout(TIMEOUT_SECONDS)
            body = self.rfile.read(int(raw_length))
            if len(body) != int(raw_length):
                raise ValueError("Incomplete gateway request")
            headers = {"Accept": "application/json", "Content-Type": "application/json", "Accept-Encoding": "identity"}
            if self.surface == "backend" and self.headers.get("Authorization"):
                headers["Authorization"] = self.headers["Authorization"]
            connection.request(self.command, self.path, body=body, headers=headers)
            response = connection.getresponse()
            if 300 <= response.status < 400 or response.getheader("Content-Encoding", "identity") != "identity":
                raise ValueError("Gateway redirect or encoding rejected")
            data = bounded_read(response, connection)
            self.send_response(response.status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (OSError, ValueError, http.client.HTTPException):
            self.reject(502)
        finally:
            connection.close()

    def reject(self, status):
        body = b'{"error":"ISOLATED_GATEWAY_REJECTED"}'
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class AirflowGatewayHandler(GatewayHandler):
    """호스트의 단일 DAG dispatch와 상태 조회만 고정 내부 Airflow로 전달한다."""

    surface = "airflow"
    destination = ("airflow-api-server", 8080)


class SourceGatewayHandler(GatewayHandler):
    """원천 호출을 만들지 않는 health·호출기록 조회만 호스트에 제공한다."""

    surface = "source"
    destination = ("source-fixture", 8080)


if __name__ == "__main__":
    for port, handler in ((8081, AirflowGatewayHandler), (8082, SourceGatewayHandler)):
        server = ThreadingHTTPServer(("0.0.0.0", port), handler)  # noqa: S104 - 컨테이너 안 e2e 픽스처 서버
        Thread(target=server.serve_forever, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8080), GatewayHandler).serve_forever()  # noqa: S104 - 컨테이너 안 e2e 픽스처 서버
