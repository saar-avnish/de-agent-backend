# `planner.json` Contract Specification (Stage 1)

Validated strictly by Pydantic v2 (`src/de_agent/contracts/planner_schema.py`).

---

## 1. Root Object (`PlannerContract`)

| Field | Type | Required | Description |
|---|---|---|---|
| `project_name` | `string` | Yes | Valid SQL identifier (`^[a-zA-Z_][a-zA-Z0-9_]*$`). |
| `warehouse` | `string` | No (default `duckdb`) | Target adapter dialect (`duckdb`, `bigquery`, `snowflake`). |
| `domain` | `string` | Yes | Primary business domain (e.g., `sales`, `finops`, `finance`). |
| `sources` | `SourceSpec[]` | No (default `[]`) | Upstream raw source definitions scaffolded into `_sources.yml`. |
| `models` | `ModelSpec[]` | No (default `[]`) | Medallion/Kimball model contracts to validate and synthesize. |

---

## 2. Model Contract (`ModelSpec`)

| Field | Type | Constraints / Rules |
|---|---|---|
| `name` | `string` | Must match `^[a-zA-Z_][a-zA-Z0-9_]*$` and obey strict Medallion layer prefix alignment. |
| `layer` | `"staging" \| "intermediate" \| "mart"` | `staging` $\rightarrow$ `stg_*`; `intermediate` $\rightarrow$ `int_*`; `mart` $\rightarrow$ `dim_*` or `fct_*`. |
| `domain` | `string` | Non-empty business domain name. |
| `estimated_row_count` / `row_count` | `integer` | `>= 0` (`greater_than_equal` enforced). Used by GoF `MaterializationRouter`. |
| `is_time_series` | `boolean` | Combined with `>= 1,000,000` rows selects `IncrementalMergeStrategy`. |
| `grain` | `string[]` | Non-empty (`min_length=1`) natural/primary key columns; checked for DRY uniqueness per domain in `mart`. |
| `scd_type` | `"type_0" \| "type_1" \| "type_2" \| null` | `type_2` enforces/injects `valid_from`, `valid_to`, and `is_current` columns. |
| `dependencies` | `string[]` | Accepts `source('src', 'tbl')`, dotted `src.tbl`, `ref('model')`, or plain model/table names. |
| `columns` | `ColumnSpec[]` | Column types, `data_tests` (`unique`, `not_null`, etc.), and PII governance (`is_pii: true` requires non-empty `pii_type`). |
| `tdd_fixtures` | `TddFixtureSpec[]` | Synthesized into dbt 1.8+ native YAML `unit_tests` (`given` / `expect`). |
