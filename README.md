# mate-pipelines

Airflow data pipelines for Mate.

## Initial Scope

- Collect Nara bidding notice source payloads.
- Send raw JSON batches to `mate-backend` internal ingestion APIs.
- Keep orchestration, retry, and backfill logic outside the Spring Boot API server.

## Codex Harness

This repository has its own pipeline-specific Codex harness.

```bash
.agents/bin/workflow design
.agents/bin/workflow implement
.agents/bin/workflow test
.agents/bin/workflow review
.agents/bin/workflow inspect
```

The harness is intentionally different from `mate-backend`: it focuses on Airflow DAG safety, retry/idempotency, source payload preservation, backend ingestion boundaries, and pipeline tests.

## Airflow Study Mode

Airflow is also a learning target for interviews and real operation. Follow [docs/study-method.md](docs/study-method.md) when studying or explaining Airflow.

In study mode, the assistant explains architecture, low-level mechanics, commands, expected results, Mate application, and interview answers. The user directly runs installation, setup, Airflow UI checks, DAG triggers, and local commands.

## Local Airflow

Local Airflow is run with Docker Compose. This setup is for local learning and development, not production.

The local stack contains:

- `airflow-postgres`: Airflow metadata DB. This is separate from the Mate service DB.
- `airflow-init`: one-time initialization for Airflow DB migration and local folder permissions.
- `airflow-api-server`: Airflow UI/API server exposed on `localhost:8080`.
- `airflow-scheduler`: schedules DAG runs and task execution.
- `airflow-dag-processor`: parses DAG files under `dags/`.

### 1. Create Local Environment File

```bash
cp .env.example .env
```

This copies safe local defaults for the Airflow image, local UI account, and development-only auth secret.

### 2. Validate Compose Configuration

```bash
docker compose --env-file .env config
```

This checks whether `docker-compose.yaml` and `.env` can be parsed before starting containers.

### 3. Start Airflow

```bash
docker compose --env-file .env up
```

Airflow UI will be available at:

```text
http://localhost:8080
```

Airflow 3 uses the Simple auth manager by default in this local setup. The API server logs print the generated local admin password when the container starts.

To find the local admin login hint, inspect the API server logs:

```bash
docker compose --env-file .env logs airflow-api-server
```

Look for the line that names the `admin` user password. This password is for local development only.

### 4. Stop Airflow

```bash
docker compose --env-file .env down
```

This stops the containers but keeps the Airflow metadata DB volume.

To delete the local Airflow metadata DB as well:

```bash
docker compose --env-file .env down --volumes
```

Use `--volumes` only when resetting local Airflow state is intentional.
