# 03. Backend Boundary

- Pipelines should not directly mutate the Mate application schema unless the user explicitly approves a separate architecture decision.
- The normal path is:
  1. Airflow calls external source APIs.
  2. Airflow sends raw payload batches to backend internal ingestion APIs.
  3. Backend stores raw JSON and normalizes domain tables.
- Backend internal APIs must be versioned or contract-stable enough for DAGs to call safely.
- Keep request and response DTO examples in `implementation_plan.md` during design.
- Do not duplicate domain validation rules in Airflow when backend already owns them.
- Airflow may perform transport-level validation: response shape exists, required source metadata exists, payload is serializable, backend accepted the batch.
