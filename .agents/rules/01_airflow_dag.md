# 01. Airflow DAG Rules

- DAG files should primarily describe orchestration: schedule, task graph, retries, dependencies, and parameters.
- Do not call external APIs, databases, filesystems, or expensive parsing code at DAG module import time.
- Keep top-level code deterministic and lightweight so the scheduler can parse DAGs safely.
- Prefer explicit `dag_id`, `start_date`, `catchup`, `tags`, `default_args`, and task names.
- Task IDs should be stable and descriptive, such as `collect_bid_notice_list` or `send_raw_payloads_to_backend`.
- Avoid dynamic DAG generation until the static DAG shape becomes painful.
- Keep DAG dependency shape easy to explain with a simple left-to-right flow.
