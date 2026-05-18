# 04. Config, Secrets, And Logging

- Do not commit real service keys, API tokens, passwords, cookies, or session values.
- Use Airflow Connections, Airflow Variables, environment variables, or local `.env` files for runtime configuration.
- `.env` files containing secrets should stay out of git.
- Logs must be useful for operation: include operation name, query window, page number, request key, count, status, and elapsed time.
- Logs must not expose service keys, authorization headers, raw personal identifiers, or full sensitive payloads.
- Timeouts and retry counts should be explicit for external HTTP calls.
- Prefer English structured log fields for machine-searchable operation logs.
