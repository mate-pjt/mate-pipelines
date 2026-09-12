"""격리 E2E에서만 공식 결과 URL 6개의 transport를 실제 원천 중계로 연결한다.

운영 collector의 공식 URL 검산과 응답 해석은 그대로 수행된다. 이 파일은 제품 배포에 포함하지
않으며 test compose의 PYTHONPATH에서만 활성화된다. 원문·키·URL query를 출력하지 않는다.
"""

import os


OFFICIAL_BASE = "https://apis.data.go.kr/1230000/as/ScsbidInfoService"
RESULT_OPERATIONS = frozenset({
    "getOpengResultListInfoCnstwk", "getScsbidListSttusCnstwk", "getOpengResultListInfoCnstwkPreparPcDetail",
    "getOpengResultListInfoOpengCompt", "getOpengResultListInfoFailing", "getOpengResultListInfoRebid",
})


def routed_url(method, url):
    """정확한 공식 GET endpoint만 바꾸며 다른 URL·query·method는 이 중계에 보내지 않는다."""
    if method == "GET" and url in {f"{OFFICIAL_BASE}/{operation}" for operation in RESULT_OPERATIONS}:
        return "http://source-fixture:8080/results/" + url.rsplit("/", 1)[-1]
    return url


def install():
    """명시 격리 설정에서만 requests의 전송 목적지를 고정하고 기존 params·응답 처리는 보존한다."""
    if os.environ.get("MATE_E2E_RESULT_TRANSPORT") != "fixed-source-relay":
        return
    import requests

    original = requests.sessions.Session.request

    def request(session, method, url, *args, **kwargs):
        """원천의 공식 URL 검산 후 전송만 교체하며 수집 응답을 생성하거나 수정하지 않는다."""
        return original(session, method, routed_url(method.upper(), url), *args, **kwargs)

    requests.sessions.Session.request = request


install()
