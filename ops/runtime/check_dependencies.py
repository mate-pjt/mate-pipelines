"""고정 기반 이미지가 약속한 Python·Airflow·provider 조합인지 네트워크 없이 확인한다."""

from importlib.metadata import version
import sys


EXPECTED_VERSIONS = {
    "apache-airflow": "3.2.1",
    "apache-airflow-providers-standard": "1.12.3",
    "apache-airflow-providers-fab": "3.6.1",
    "apache-airflow-providers-postgres": "6.6.3",
    "psycopg2-binary": "2.9.11",
}


def check_dependencies() -> None:
    """패키지를 재설치하지 않고 기반 이미지 계약 불일치를 build 실패로 드러낸다."""
    if sys.version_info[:2] != (3, 13):
        raise RuntimeError("Runtime requires Python 3.13")
    for distribution, expected in EXPECTED_VERSIONS.items():
        if version(distribution) != expected:
            raise RuntimeError(f"Runtime dependency contract mismatch: {distribution}")


if __name__ == "__main__":
    check_dependencies()
    print("Runtime dependency contract verified.")
