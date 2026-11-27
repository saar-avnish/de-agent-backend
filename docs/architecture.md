# Architecture Overview (`de-agent-v2`)

`de-agent-v2` is organized as a strictly decoupled 3-tier monorepo designed for Stage 1–2 Data Engineering governance, graph validation, and dbt 1.8+ TDD synthesis with **zero host disk footprint** and **zero browser storage**.

---

## 1. Three-Tier Separation

| Tier | Directory | Responsibilities & Boundaries |
|---|---|---|
| **Frontend Console** | `frontend/` | React + TypeScript UI (`PlanStudioPage`, `GateMonitorPage`, `DbtInitModal`, `Navbar`). Pure stateless view layer synced via `frontend/src/services/api.ts` using `import.meta.env.VITE_API_BASE_URL` with `/api` proxy fallback. Zero `localStorage`/`sessionStorage` and zero embedded test presets. |
| **API Control Plane** | `backend/` | Thin FastAPI REST gateway (`backend/api/routes.py`), Pydantic v2 contract schemas (`backend/contracts/`), 2-Stage Chain of Responsibility (`backend/pipeline/gate_chain.py`), ephemeral dbt CLI Adapter (`backend/dbt_runtime/dbt_adapter.py`), and pluggable server-side storage (`backend/storage/`). |
| **Domain Engine** | `agent/` | Pure domain engine exposing clean public interfaces via `agent/__init__.py`. Contains graph analyzers (`dag_sorter.py`, `dry_checker.py`, `blast_radius.py`), GoF synthesizers (`materialization_strategy.py`, `yaml_builder.py`, `project_scaffolder.py`), and bounded self-healing (`stage2_repair_agent.py`). Zero dependencies on `fastapi`, `starlette`, `backend.api`, or `backend.storage`. |

---

## 2. Gate Chain & Ephemeral Execution Flow

1. **Stage 1 (`ContractGateHandler`)**: Validates incoming `planner.json` payloads against `PlannerContract` (Medallion prefixes, non-negative `row_count`, non-empty `grain`, SCD Type-2 metadata, and mandatory PII classification). Failures short-circuit immediately.
2. **Stage 2 (`GraphAndDbtGateHandler`)**:
   - **Kahn's DAG Sort (`DagSorter`)**: Detects cycles and resolves source vs. model dependencies (`source('src', 'tbl')`, dotted `src.tbl`, and `ref('model')`).
   - **Kimball DRY Grain Check (`DryGrainChecker`)**: Rejects duplicate mart grains within the same domain.
   - **Blast Radius Check (`BlastRadiusAnalyzer`)**: Compares against injected manifest data from `artifact_store` and requires `_v2` suffixing on breaking column drops.
   - **Scaffolding & Synthesis (`ProjectScaffolder`, `YamlBuilder`, `MaterializationRouter`)**: Applies GoF Strategy (`view` `<100k`, `table` `>=100k`, `incremental` `>=1M` time-series) and scaffolds `_sources.yml`, `_<model>_properties.yml` (with dbt 1.8+ `unit_tests`), SQL stubs, and `:memory:` DuckDB `profiles.yml` inside `tempfile.TemporaryDirectory()`.
   - **Bounded Self-Healing Parse (`Stage2RepairAgent`)**: Runs `dbt parse` and repairs YAML quoting, dotted `ref()` macros, or missing stubs (up to 3 attempts).
3. **Artifact & Telemetry Capture**: Before the `TemporaryDirectory` exits and cleans up all temporary files, `artifact_store.capture_artifacts()` persists filtered artifacts (`YAML`, `SQL`, `manifest.json`, `dbt.log`) and `execution_store.save()` persists the `ExecutionReport`.
