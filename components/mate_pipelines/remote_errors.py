from enum import StrEnum


class RemoteErrorType(StrEnum):
    """외부 시스템 호출 실패를 Mate 공통 기준으로 분류한다."""

    TIMEOUT = "TIMEOUT"
    CONNECTION_ERROR = "CONNECTION_ERROR"
    RATE_LIMITED = "RATE_LIMITED"
    REMOTE_SERVER_ERROR = "REMOTE_SERVER_ERROR"
    AUTHENTICATION_ERROR = "AUTHENTICATION_ERROR"
    INVALID_REQUEST = "INVALID_REQUEST"
    CONTRACT_ERROR = "CONTRACT_ERROR"
    REMOTE_BUSINESS_ERROR = "REMOTE_BUSINESS_ERROR"
    UNKNOWN_REMOTE_ERROR = "UNKNOWN_REMOTE_ERROR"


class RemoteCallError(RuntimeError):
    """비밀값과 원문 응답 없이 외부 호출 실패의 운영 속성만 전달한다."""

    def __init__(
        self,
        message: str,
        *,
        remote_system: str,
        error_type: RemoteErrorType,
        retryable: bool,
        http_status: int | None = None,
        result_code: str | None = None,
    ) -> None:
        super().__init__(message)
        self.remote_system = remote_system
        self.error_type = error_type
        self.retryable = retryable
        self.http_status = http_status
        self.result_code = result_code


def classify_http_status(status_code: int) -> tuple[RemoteErrorType, bool]:
    """나라장터와 Backend가 함께 사용하는 HTTP 상태 분류 규칙이다."""

    if status_code == 408:
        return RemoteErrorType.TIMEOUT, True
    if status_code == 429:
        return RemoteErrorType.RATE_LIMITED, True
    if 500 <= status_code <= 599:
        return RemoteErrorType.REMOTE_SERVER_ERROR, True
    if status_code in (401, 403):
        return RemoteErrorType.AUTHENTICATION_ERROR, False
    if 400 <= status_code <= 499:
        return RemoteErrorType.INVALID_REQUEST, False

    return RemoteErrorType.UNKNOWN_REMOTE_ERROR, True
