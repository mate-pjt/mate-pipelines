#!/usr/bin/env bash
# 실행 이미지와 동일한 packaged layer에서 합성 QC를 수행한다. 실제 API/DB에는 접속하지 않는다.
set -euo pipefail

docker buildx build --platform linux/amd64 --network=none --load \
  --target verification --tag mate-pipelines:ci-verification .
docker buildx build --platform linux/amd64 --network=none --load \
  --target runtime --tag mate-pipelines:ci-runtime .

docker run --rm --pull never --network none --read-only \
  --tmpfs /tmp:rw,nosuid,size=1g --cap-drop ALL --security-opt no-new-privileges \
  -e AIRFLOW_HOME=/tmp/airflow \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow/airflow.db \
  -e MATE_RUNTIME_IMAGE_QC=1 \
  -e MATE_BACKEND_BASE_URL=http://backend.test \
  -e MATE_BACKEND_INGESTION_TOKEN=test-token \
  --entrypoint /bin/bash mate-pipelines:ci-verification -euc \
  'airflow db migrate >/tmp/migration.log 2>&1 || { tail -n 35 /tmp/migration.log; exit 1; }; python -m unittest discover -s tests -p "test_*.py" -q'

# 실제 기본 entrypoint를 통과한 버전 확인과 최종 runtime의 오염/권한 검사.
docker run --rm --pull never --network none --read-only \
  --tmpfs /tmp:rw,nosuid,size=256m --cap-drop ALL --security-opt no-new-privileges \
  -e AIRFLOW_HOME=/tmp/airflow mate-pipelines:ci-runtime
docker run --rm --pull never --network none --read-only --cap-drop ALL \
  --security-opt no-new-privileges -i --entrypoint python mate-pipelines:ci-runtime - <<'PY'
import os
import stat
from pathlib import Path

assert os.getuid() == 50000
root = Path("/opt/mate")
for name in ("tests", ".github", ".git", ".env", ".env.example", "docker-compose.yaml", "README.md"):
    assert not (root / name).exists(), name
for path in root.rglob("*"):
    assert not path.is_symlink(), path
    assert path.suffix != ".pyc", path
    if path.is_file():
        info = path.stat()
        assert info.st_uid == 0 and not info.st_mode & (stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH), path
print("Runtime inventory passed; no project tests or development settings.")
PY
