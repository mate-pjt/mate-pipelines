"""운영에서 재시작 없이 코드를 바꾸기 위해, 배포가 놓아 둔 릴리스 폴더를 버전으로 읽는다."""

import os
from pathlib import Path

from airflow.dag_processing.bundles.base import BaseDagBundle


class ReleaseBundle(BaseDagBundle):
    """`<root>/<버전>` 폴더 하나를 DAG 코드 한 벌로 제공한다.

    새 실행은 `<root>/current` 링크가 가리키는 버전으로 시작한다. Airflow가 그 버전을 실행에 기록하므로,
    도중에 링크가 바뀌어도 이미 시작한 실행의 남은 작업과 재시도는 처음 버전의 폴더를 계속 쓴다.
    폴더를 만들고 링크를 바꾸는 일은 배포만 한다. 여기서는 읽기만 한다.
    """

    supports_versioning = True

    def __init__(self, *, root: str, **kwargs) -> None:
        super().__init__(**kwargs)
        self._root = Path(root)
        self._release = self.version or self._current()

    def _current(self) -> str:
        return os.readlink(self._root / "current")

    @property
    def path(self) -> Path:
        """링크가 아닌 실제 폴더를 돌려준다. 파일을 읽는 도중 링크가 바뀌어도 두 버전이 섞이지 않는다."""
        return self._root / self._release

    def get_current_version(self) -> str:
        return self._release

    def refresh(self) -> None:
        """버전을 정해 만든 bundle은 이미 시작한 실행의 것이므로 링크가 바뀌어도 따라가지 않는다."""
        if not self.version:
            self._release = self._current()
