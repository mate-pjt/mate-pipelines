# 05. Testing Rules

- DAGs are production code and need tests.
- At minimum, validate that DAG files import successfully.
- Test task logic outside Airflow when possible by moving it into normal Python modules.
- Use fixtures for Nara API responses and backend ingestion responses.
- Mock network calls in unit tests.
- Add idempotency tests for retry-sensitive behavior.
- Add failure-path tests for malformed payloads, empty pages, API errors, backend rejection, and timeout handling.
- Run slice-scoped tests during a slice and a full available test suite before final completion.
