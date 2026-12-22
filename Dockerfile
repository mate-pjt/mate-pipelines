FROM apache/airflow:3.2.1-python3.13@sha256:069285a766069fc32c6c3a6d6dafc3838936d8b9e71e9e2184126d96b2b8452a AS base

# 수집 코드만 따로 모아 아래에서 레이어 하나로 옮긴다.
FROM base AS code
USER root
COPY --chown=0:0 dags/ /code/dags/
COPY --chown=0:0 components/ /code/components/
RUN chmod -R a-w /code

FROM base AS packaged
USER root
# 실행 코드는 writable AIRFLOW_HOME 밖에 두어 로그/설정 생성과 소스 소유권을 분리한다.
COPY --chown=0:0 config/ /opt/mate/config/
COPY --chown=0:0 plugins/ /opt/mate/plugins/
COPY --chown=0:0 ops/runtime/ /opt/mate/ops/runtime/
RUN chmod -R a-w /opt/mate

ENV PYTHONPATH=/opt/mate/components:/opt/mate/config:/home/airflow/.local/lib/python3.13/site-packages \
    PYTHONDONTWRITEBYTECODE=1 \
    AIRFLOW__CORE__EXECUTOR=LocalExecutor \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/mate/dags \
    AIRFLOW__CORE__PLUGINS_FOLDER=/opt/mate/plugins \
    AIRFLOW__CORE__LOAD_EXAMPLES=false \
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=true \
    AIRFLOW__LOGGING__LOGGING_CONFIG_CLASS=log_config.LOGGING_CONFIG

USER 50000:0
RUN python /opt/mate/ops/runtime/check_dependencies.py && python -m pip check
ENTRYPOINT ["/usr/bin/dumb-init", "--", "python", "/opt/mate/ops/runtime/entrypoint.py"]
# 명령을 생략한 컨테이너는 scheduler나 수집을 시작하지 않는다.
CMD ["version"]
# 코드는 반드시 마지막 레이어다. 배포는 이 레이어만 다르면 코드만 바뀐 것으로 보고 서비스를 재시작하지 않는다.
# 이 줄 뒤에 레이어를 더하면 그 변경이 운영에 적용되지 않은 채 넘어갈 수 있다.
COPY --from=code /code/ /opt/mate/

# 검증 target만 테스트/개발 구성을 갖는다. component는 위 packaged layer 그대로 검사한다.
FROM packaged AS verification
USER root
COPY --chown=0:0 tests/ /opt/mate/tests/
COPY --chown=0:0 .github/workflows/ci.yml /opt/mate/.github/workflows/ci.yml
COPY --chown=0:0 docker-compose.yaml Dockerfile .dockerignore /opt/mate/
COPY --chown=0:0 .env.example .gitattributes README.md implementation_plan.md /opt/mate/
COPY --chown=0:0 docs/nara-local-runbook.md /opt/mate/docs/nara-local-runbook.md
USER 50000:0
WORKDIR /opt/mate

# 기본 build/publish 산출물에는 tests, 개발 Compose, CI 파일이 들어가지 않는다.
FROM packaged AS runtime
