# Data Engineering Agent — Backend & Domain Engine (`de-agent-backend`)

Installable Python package repository containing the **FastAPI Control Plane (`backend/`)** and the **Pure Data Engineering Domain Engine (`agent/`)** strictly through Stage 2.

---

## Package Separation

1. **`agent/` (Pure Domain Engine):**
   - Zero dependencies on `fastapi`, `starlette`, `backend.api`, or `backend.storage`.
   - **`agent/analyzer/`**: `DagSorter` (Kahn's topological sort + cycle path detection), `DryGrainChecker` (Kimball DRY grain enforcement), and `BlastRadiusAnalyzer` (`_v2` breaking schema drift detection).
   - **`agent/synthesizer/`**: `MaterializationRouter` (GoF Strategy: `ViewStrategy`, `TableStrategy`, `IncrementalMergeStrategy`), `YamlBuilder` (GoF Builder for `_sources.yml`, `_<model>_properties.yml`, and dbt 1.8+ native `unit_tests`), and `ProjectScaffolder`.
   - **`agent/loop/`**: `Stage2RepairAgent` (bounded self-healing loop up to 3 attempts for YAML/SQL/dbt parse issues).

2. **`backend/` (API Control Plane & Runtime):**
   - **`backend/contracts/`**: Stage 1 Pydantic v2 `PlannerContract` (non-negative `row_count`, strict Medallion prefixes, SCD Type-2 columns, mandatory PII classification) and `ExecutionReport` schemas.
   - **`backend/pipeline/gate_chain.py`**: GoF Chain of Responsibility linking Stage 1 (`ContractGateHandler`) &rarr; Stage 2 (`GraphAndDbtGateHandler`) inside ephemeral `tempfile.TemporaryDirectory()` sandboxes.
   - **`backend/dbt_runtime/dbt_adapter.py`**: GoF Adapter executing `dbt debug` and `dbt parse` with `:memory:` DuckDB (zero `.duckdb` files on disk).
   - **`backend/storage/`**: Thread-safe `execution_store` and pluggable `artifact_store` (`InMemoryArtifactStore` / `CloudObjectArtifactStore`).
   - **`backend/api/routes.py`**: Thin FastAPI REST endpoints.

---

## REST API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Gateway health and supported stage status. |
| `POST` | `/api/dbt/init` | Verifies dbt runtime in an ephemeral `:memory:` sandbox. |
| `GET` | `/api/dbt/runtime` | Returns active `RuntimeConfig`. |
| `POST` | `/api/stages/run-to-stage-2` | Runs Stage 1 &rarr; Stage 2 gate chain and captures artifacts/telemetry. |
| `GET` | `/api/stages/executions/latest` | Retrieves latest `ExecutionReport` from server state. |
| `GET` | `/api/stages/executions/{exec_id}` | Retrieves specific `ExecutionReport`. |
| `GET` | `/api/stages/executions/{exec_id}/artifacts` | Retrieves captured YAML, SQL, `manifest.json`, and `dbt.log` artifacts. |
| `GET` | `/api/stages/workspace-files` | Retrieves filtered human-readable artifacts from the latest run. |

---

## Environment Variables & Local Startup

```bash
cp .env.example .env
pip install -r requirements.txt
pip install -e .
uvicorn backend.main:app --host 127.0.0.1 --port 8000 --reload
```

API docs available at `http://127.0.0.1:8000/docs`. Additional design specifications live in `docs/architecture.md` and `docs/planner_contract_spec.md`.
