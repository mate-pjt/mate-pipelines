# mate-pipelines

Airflow data pipelines for Mate.

## Initial Scope

- Collect Nara bidding notice source payloads.
- Send raw JSON batches to `mate-backend` internal ingestion APIs.
- Keep orchestration, retry, and backfill logic outside the Spring Boot API server.
