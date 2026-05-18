---
name: airflow-dag-designer
description: Design Airflow DAGs for Mate data pipelines with clear data contracts, schedules, retries, backfill, and backend boundaries.
---

# Airflow DAG Designer

## Instructions

When designing a pipeline, build shared understanding in this order:

1. Source
   - Which external API, file, queue, or database is the source?
   - What operation names, parameters, pagination, rate limits, and error formats exist?
2. Business goal
   - What user-facing feature will this data support?
   - Is this raw preservation, normalized domain data, recommendation index, or analytics?
3. Ownership boundary
   - What does Airflow do?
   - What does the Spring backend do?
   - What schema or API contract connects them?
4. Schedule and backfill
   - How often does it run?
   - What time window does one run own?
   - Can old dates be reprocessed?
5. Task graph
   - What are the tasks?
   - What does each task input, output, and store?
   - Which tasks can run in parallel?
6. Reliability
   - Retry policy, timeout, idempotency key, deduplication, partial failure handling.
7. Observability
   - Logs, counters, status table, failed payload inspection, alert candidates.
8. Test plan
   - DAG import, task function tests, API client mocks, backend contract tests.

Ask one question at a time. Always provide a recommended answer.
