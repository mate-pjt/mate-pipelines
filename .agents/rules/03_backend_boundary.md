# 03. Backend Boundary

- Pipelines mutate Mate domain data through the Backend ingestion API. A separate approved architecture decision defines any additional boundary.
- The normal path is:
  1. Airflow calls external source APIs.
  2. Airflow sends raw payload batches to backend internal ingestion APIs.
  3. Backend stores raw JSON and normalizes domain tables.
- Backend internal APIs must be versioned or contract-stable enough for DAGs to call safely.
- Keep request and response DTO examples in `implementation_plan.md` during design.
- Backend owns domain validation rules; Airflow owns transport-level validation.
- Airflow may perform transport-level validation: response shape exists, required source metadata exists, payload is serializable, backend accepted the batch.
