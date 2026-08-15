# Testing Rules

Tests protect the approved PR slice contract and operational risk.

```text
implement  focused unittest or DAG import check for the coding step
test       approved PR-slice matrix
review     finding-scoped validation
inspect    airflow db migrate + full unittest/DAG suite
PR CI      the same full suite in an Airflow clean environment
```

Risk checks cover DAG import, dependency shape, pagination, empty and malformed payloads, timeout, rate limit, retry, idempotency, duplicate delivery, Backend rejection, data preservation, secret logging, and silent failure.

Fixtures express source and Backend contracts. Assertions verify observable outcomes, stored state, task state, and emitted errors. Coverage and test counts remain diagnostic signals.
