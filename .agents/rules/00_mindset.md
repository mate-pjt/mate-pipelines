# 00. Pipeline Mindset

- Airflow is the orchestration layer, not the business domain owner.
- Spring backend owns Mate domain normalization, API contracts, and application schema writes.
- Pipelines own collection timing, retries, pagination, backfill, raw payload delivery, and operational visibility.
- Prefer boring, observable, repeatable pipelines over clever DAG tricks.
- Design for reruns first. Every task may be retried, backfilled, or manually triggered.
