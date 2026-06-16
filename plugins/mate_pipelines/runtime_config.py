import os


def get_required_env(name: str) -> str:
    # service key, backend base URL처럼 없으면 task가 의미 있게 실행될 수 없는 설정에 사용한다.
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Required environment variable is missing: {name}")

    return value


def get_optional_env(name: str) -> str | None:
    # token처럼 환경에 따라 없을 수도 있는 설정에 사용한다.
    value = os.getenv(name)
    return value or None


def get_env(name: str, default: str) -> str:
    # URL이나 response type처럼 안전한 기본값이 있는 문자열 설정에 사용한다.
    return os.getenv(name, default)


def get_env_int(name: str, default: int) -> int:
    # Docker Compose 환경변수는 문자열로 들어오므로 숫자 설정은 여기서 int로 변환한다.
    value = os.getenv(name)
    if value is None or value == "":
        return default

    return int(value)


def join_url(base_url: str, path: str) -> str:
    # base URL의 끝 slash와 path의 시작 slash가 달라도 정확히 하나의 slash로 이어 붙인다.
    return f"{base_url.rstrip('/')}/{path.lstrip('/')}"
