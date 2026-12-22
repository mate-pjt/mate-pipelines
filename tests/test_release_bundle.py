"""릴리스 폴더를 버전으로 읽는 bundle이 실행 도중의 코드 교체에서 두 버전을 섞지 않는지 확인한다."""

import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "config"))

from airflow.utils.file import list_py_file_paths  # noqa: E402
from release_bundle import ReleaseBundle  # noqa: E402


class ReleaseBundleTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="mate-release-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        for release in ("old", "new"):
            (self.root / release).mkdir()
        self.point_to("old")

    def point_to(self, release):
        """배포처럼 링크를 한 번에 바꾼다."""
        (self.root / "next").symlink_to(release)
        os.replace(self.root / "next", self.root / "current")

    def bundle(self, version=None):
        return ReleaseBundle(name="dags-folder", root=str(self.root), version=version)

    def test_new_run_uses_current_release_and_reports_it_as_the_version(self):
        self.assertTrue(ReleaseBundle.supports_versioning)
        self.assertEqual(self.bundle().get_current_version(), "old")
        self.point_to("new")
        self.assertEqual(self.bundle().get_current_version(), "new")
        self.assertEqual(self.bundle().path, self.root / "new")

    def test_started_run_keeps_its_release_after_the_switch(self):
        self.point_to("new")
        pinned = self.bundle(version="old")
        pinned.refresh()
        self.assertEqual(pinned.path, self.root / "old")
        self.assertEqual(pinned.get_current_version(), "old")

    def test_loaded_bundle_changes_path_and_version_together_only_on_refresh(self):
        loaded = self.bundle()
        self.point_to("new")
        self.assertEqual((loaded.path, loaded.get_current_version()), (self.root / "old", "old"))
        loaded.refresh()
        self.assertEqual((loaded.path, loaded.get_current_version()), (self.root / "new", "new"))

    def test_release_folder_exposes_only_dag_files(self):
        """배포가 만드는 폴더처럼 dags와 components를 한곳에 두어도 DAG 파일만 읽어야 한다."""
        release = self.root / "old"
        for source in (ROOT / "dags", ROOT / "components"):
            for path in source.rglob("*"):
                if path.is_file() and (path.suffix == ".py" or path.name == ".airflowignore"):
                    target = release / path.relative_to(source)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(path.read_bytes())
        found = {Path(path).relative_to(release).as_posix() for path in list_py_file_paths(release)}
        self.assertEqual(found, {path.name for path in (ROOT / "dags").glob("*.py")})


if __name__ == "__main__":
    unittest.main()
