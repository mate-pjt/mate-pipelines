# 05. Testing Rules

- DAGs are production code and need tests.
- Treat approved backend contracts, ADRs, data invariants, and acceptance criteria as the test oracle. Current code and existing tests are evidence, not the answer.
- Classify a failure as a production defect, test defect, contract ambiguity, or environment problem before changing code or expectations.
- Preserve the expected result when the production code violates an approved contract. Change an expectation only with evidence of a contract change or a test defect.
- At minimum, validate that DAG files import successfully.
- Test task logic outside Airflow when possible by moving it into normal Python modules.
- Use fixtures for Nara API responses and backend ingestion responses.
- Mock network calls in unit tests.
- Add idempotency tests for retry-sensitive behavior.
- Add failure-path tests for malformed payloads, empty pages, API errors, backend rejection, and timeout handling.
- Run slice-scoped tests during a slice and a full available test suite before final completion.
- Use coverage as a diagnostic signal. Prefer behavior-bearing assertions and narrowly justified exclusions over metric-only tests or production changes.
