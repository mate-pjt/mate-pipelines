# 04. Config, Secrets, And Logging

- Never read, print, log, or commit passwords, access tokens, API keys, real environment values, or private payloads. Runtime code uses Airflow Connections, approved Variables, environment references, or local ignored `.env` files.
- Repository configuration and tests use safe placeholders.
- Logs must be useful for operation: include operation name, query window, page number, request key, count, status, and elapsed time.
- Logs contain safe identifiers and structured outcomes; sensitive payloads remain in the approved evidence store.
- Timeouts and retry counts should be explicit for external HTTP calls.
- Prefer English structured log fields for machine-searchable operation logs.
