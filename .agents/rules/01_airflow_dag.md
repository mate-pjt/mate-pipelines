# 01. Airflow DAG Rules

- DAG files should primarily describe orchestration: schedule, task graph, retries, dependencies, and parameters.
- DAG import must not execute external API, database, filesystem I/O, or heavy parsing. That work runs inside task execution.
- Keep top-level code deterministic and lightweight so the scheduler can parse DAGs safely.
- Prefer explicit `dag_id`, `start_date`, `catchup`, `tags`, `default_args`, and task names.
- Task IDs should be stable and descriptive, such as `collect_bid_notice_list` or `send_raw_payloads_to_backend`.
- Start with a static DAG shape and introduce generation when repeated declarations justify it.
- Keep DAG dependency shape easy to explain with a simple left-to-right flow.
