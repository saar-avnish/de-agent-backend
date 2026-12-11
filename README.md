# de-agent-backend

FastAPI control plane and pure domain engine for the Data Engineering Agent. It validates a planner
contract, synthesizes a dbt project with warehouse-native SQL (DuckDB, BigQuery, Snowflake), verifies it
with dbt, and gates promotion to production behind RBAC and a GitOps export.

## Project layout

```
src/de_agent/
├── agent/            Pure domain engine. No fastapi/starlette imports (enforced by ruff + tests)
│   ├── analyzer/     DAG sort, grain DRY check, blast radius
│   ├── loop/         Bounded Stage 2 repair loop
│   └── synthesizer/  SQL generator + linter, YAML builder, scaffolder, GitOps exporter
├── api/              FastAPI routes
├── contracts/        Pydantic v2 planner contract and execution report schemas
├── dbt_runtime/      dbt CLI adapter (in-memory DuckDB sandbox, offline cloud dialects)
├── pipeline/         Stage 1-4 gate chain, orchestrator, production approval gate
├── security/         Header-based RBAC and PII redaction
├── storage/          Execution store, artifact store, Stage 4 audit log
├── main.py           ASGI app (`de_agent.main:app`)
└── __main__.py       `python -m de_agent` / `de-agent-api`
tests/
├── unit/             Fast, dependency-free tests (engine, RBAC, layering rules)
└── api/              API smoke tests (no dbt invocation)
docs/                 Architecture and planner contract spec
```

End-to-end and pipeline tests live in the sibling [`de-agent-tests`](https://github.com/saar-avnish/de-agent-tests) repository.

## Getting started

Requires Python 3.11+.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pre-commit install                 # optional: lint/format on commit
cp .env.example .env

de-agent-api                       # or: python -m de_agent
# dev reload: uvicorn de_agent.main:app --reload
```

API docs: http://127.0.0.1:8000/docs

## Development commands

| Task | Command |
|---|---|
| Lint | `ruff check src tests` |
| Format | `ruff format src tests` |
| Type check | `mypy` |
| Tests | `pytest` |
| Tests with coverage | `pytest --cov` |

CI (`.github/workflows/ci.yml`) runs lint, format check and mypy, runs the tests on Python 3.11–3.13, and builds the Docker image.

## Configuration

All settings are environment variables; see [`.env.example`](.env.example) for the full list and defaults.

| Variable | Default | Purpose |
|---|---|---|
| `BACKEND_HOST` / `BACKEND_PORT` | `127.0.0.1` / `8000` | Bind address for `de-agent-api` |
| `CORS_ORIGINS` | `*` | Comma-separated allowed origins |
| `ARTIFACT_STORE_BACKEND` | `memory` | `memory`, `s3` or `gcs` |
| `STAGE4_AUDIT_DB_PATH` | unset (in-memory) | SQLite file for the Stage 4 audit trail |
| `DBT_BIGQUERY_*`, `DBT_SNOWFLAKE_*` | unset | Live cloud warehouse credentials (otherwise offline verification) |

## Security model

The service does **authorization only**. Identity comes from trusted upstream proxy headers
(`X-User-Id`, `X-User-Email`, `X-User-Role`, `X-Upstream-Chain`, `X-Allowed-Domains`). A request without
`X-User-Role` is treated as `viewer`, and every denial is a `403`. The proxy in front of this service
**must strip client-supplied copies of these headers**.

| Permission | admin | maintainer | contributor | viewer |
|---|:-:|:-:|:-:|:-:|
| View executions | ✓ | ✓ | ✓ | ✓ |
| Edit planner / run pipeline | ✓ | ✓ | ✓ | |
| Edit `profiles.yml`, init runtime, request promotion, view unmasked PII | ✓ | ✓ | | |
| Approve production | ✓ | | | |

## API

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Health and stage status |
| `GET` | `/api/context/actor` | Resolved actor and permissions for the caller |
| `POST` | `/api/dbt/init` | Verify the dbt runtime (DuckDB live, cloud offline unless adapter + credentials present) |
| `GET` | `/api/dbt/runtime` | Active runtime config |
| `POST` | `/api/stages/run` | Run Stages 1–3 (also `/run-to-stage-2`, `/run-to-stage-3`) |
| `GET` | `/api/stages/executions/latest` | Latest execution report |
| `GET` | `/api/stages/executions/{exec_id}` | Execution report |
| `GET` | `/api/stages/executions/{exec_id}/artifacts` | Generated SQL/YAML, manifest and logs |
| `GET` | `/api/stages/workspace-files` | Human-readable artifacts of the latest run |
| `PUT` | `/api/stages/executions/{exec_id}/profiles` | Replace `profiles.yml` (maintainer+) |
| `POST` | `/api/stages/executions/{exec_id}/request-promotion` | Stage 4: request promotion (maintainer+) |
| `POST` | `/api/stages/executions/{exec_id}/approve-production` | Stage 4: approve and export the release (admin) |
| `POST` | `/api/stages/executions/{exec_id}/reject-production` | Stage 4: reject (admin) |
| `GET` | `/api/stages/executions/{exec_id}/audit` | Stage 4 audit trail |

## Docker

```bash
docker build -t de-agent-backend .
docker run --rm -p 8000:8000 --env-file .env de-agent-backend
```

The image installs the built wheel only, runs as a non-root user, and has a `/health` healthcheck.
