"""운영 설정 누락과 암묵적 설치/마이그레이션을 막고 공식 Airflow 진입점에 위임한다."""

import os
import sys
from urllib.parse import urlsplit

from cryptography.fernet import Fernet

SERVICES = {"scheduler", "dag-processor", "api-server"}
AUTOMATIC_ACTIONS = (
    "_AIRFLOW_DB_MIGRATE", "_AIRFLOW_DB_UPGRADE", "_AIRFLOW_WWW_USER_CREATE", "_PIP_ADDITIONAL_REQUIREMENTS",
)
SPAWN_SETTING = "MATE_AIRFLOW_LOCAL_EXECUTOR_START_METHOD"


def required(environment: dict[str, str], name: str) -> str:
    """설정 값 대신 키 이름만 오류에 남기며 명시적 환경 주입 계약을 확인한다."""
    if not environment.get(name, "").strip():
        raise ValueError(f"Missing required runtime setting: {name}")
    # 다른 source가 우선되어 검사한 값과 실제 사용 값이 달라지는 것을 막는다.
    if any(environment.get(name + suffix) for suffix in ("_CMD", "_SECRET")):
        raise ValueError(f"Indirect runtime override is not supported: {name}")
    return environment[name]


def checked_environment(arguments: list[str], original: dict[str, str]) -> dict[str, str]:
    """기동 전 설정만 검사하고 scheduler에만 spawn을 적용한다. DB/API에는 접속하지 않는다."""
    environment = dict(original)
    for name in AUTOMATIC_ACTIONS:
        # 공식 entrypoint는 'false'도 non-empty로 판단해 실행하므로 문자열 전체를 거절한다.
        if environment.get(name):
            raise ValueError(f"Automatic runtime action is disabled: {name}")
    environment.pop(SPAWN_SETTING, None)
    if arguments == ["version"]:
        environment["CONNECTION_CHECK_MAX_COUNT"] = "0"
        return environment
    if not arguments or arguments[0] not in SERVICES | {"db", "pools", "users"}:
        raise ValueError("Use an explicit Airflow service or administration command")

    database = urlsplit(required(environment, "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"))
    if (database.scheme not in {"postgresql", "postgresql+psycopg2"}
            or not database.hostname or not database.username or not database.password
            or database.path in {"", "/"}
            or (database.username, database.password) == ("airflow", "airflow")):
        raise ValueError("Explicit non-development PostgreSQL metadata DB is required")
    jwt_secret = required(environment, "AIRFLOW__API_AUTH__JWT_SECRET")
    if len(jwt_secret) < 32:
        raise ValueError("Runtime JWT signing secret must contain at least 32 characters")
    try:
        Fernet(required(environment, "AIRFLOW__CORE__FERNET_KEY"))
    except (ValueError, TypeError):
        raise ValueError("A valid explicit runtime Fernet key is required") from None
    auth_manager = required(environment, "AIRFLOW__CORE__AUTH_MANAGER")
    if "simple_auth_manager" in auth_manager or environment.get(
            "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS", "false").lower() != "false":
        raise ValueError("Development SimpleAuth is not allowed in the runtime image")
    for name, expected in {
        "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
        "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "true",
    }.items():
        if required(environment, name) != expected:
            raise ValueError(f"Runtime invariant mismatch: {name}")

    if arguments[0] in SERVICES:
        backend = urlsplit(required(environment, "MATE_BACKEND_BASE_URL"))
        if (backend.scheme not in {"http", "https"} or not backend.hostname or backend.username or backend.password
                or backend.hostname == "api-test.mate-bid.com"):
            raise ValueError("Explicit production Backend endpoint is required")
        required(environment, "MATE_BACKEND_INGESTION_TOKEN")
        required(environment, "AIRFLOW__CORE__EXECUTION_API_SERVER_URL")
    if arguments[0] == "scheduler":
        environment[SPAWN_SETTING] = "spawn"
    return environment


def main() -> None:
    """dumb-init의 자식 프로세스를 공식 entrypoint로 교체해 신호와 종료 코드를 보존한다."""
    arguments = sys.argv[1:]
    try:
        environment = checked_environment(arguments, dict(os.environ))
    except ValueError as error:
        # URL 파싱 등 라이브러리 오류는 값이 섞일 수 있어 외부에는 고정 메시지만 제공한다.
        print("Airflow runtime configuration rejected; check explicit settings and disabled automatic actions.",
              file=sys.stderr)
        raise SystemExit(2) from error
    os.execve("/entrypoint", ["/entrypoint", *arguments], environment)  # noqa: S606 - 검증한 환경으로 엔트리포인트를 exec한다


if __name__ == "__main__":
    main()
