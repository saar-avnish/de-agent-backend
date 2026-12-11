from __future__ import annotations

from pathlib import Path
from typing import Any

from jinja2 import Template

from de_agent.agent.synthesizer.yaml_builder import YamlBuilder
from de_agent.contracts.planner_schema import ModelLayer, ModelSpec, PlannerContract

DBT_PROJECT_TEMPLATE = """
name: '{{ project_name }}'
version: '1.0.0'
config-version: 2
profile: '{{ project_name }}'

model-paths: ["models"]
analysis-paths: ["analyses"]
test-paths: ["tests"]
seed-paths: ["seeds"]
macro-paths: ["macros"]

target-path: "target"
clean-targets:
  - "target"
  - "dbt_packages"

models:
  {{ project_name }}:
    {% for folder in active_folders %}{{ folder }}:
      +schema: {{ folder }}
    {% endfor %}
"""

PROFILES_TEMPLATE = """
{{ project_name }}:
  target: dev
  outputs:
    dev:
      type: {{ warehouse }}
      {% if warehouse == 'duckdb' %}path: "{{ duckdb_path }}"
      {% elif warehouse == 'bigquery' %}method: oauth
      project: "{{ project_name }}"
      dataset: "analytics"
      threads: 4
      {% elif warehouse == 'snowflake' %}account: "mock_account"
      user: "mock_user"
      password: "mock_password"
      role: "mock_role"
      database: "analytics"
      warehouse: "mock_wh"
      schema: "public"
      threads: 4
      {% else %}path: "{{ duckdb_path }}"
      {% endif %}
"""


class ProjectScaffolder:
    """Scaffolds complete dbt project workspace with Kimball/Medallion layers and dbt 1.8+ TDD skeletons."""

    LAYER_FOLDER_MAP = {
        ModelLayer.STAGING: "staging",
        ModelLayer.INTERMEDIATE: "intermediate",
        ModelLayer.MART: "marts",
        ModelLayer.BRONZE: "bronze",
        ModelLayer.SILVER: "silver",
        ModelLayer.GOLD: "gold",
        ModelLayer.PLATINUM: "platinum",
    }

    def __init__(self, workspace_dir: str | Path, yaml_builder: YamlBuilder | None = None):
        self.workspace_dir = Path(workspace_dir)
        self.yaml_builder = yaml_builder or YamlBuilder()

    def scaffold(
        self,
        planner: PlannerContract,
        clean_stale: bool = True,
        profile_warehouse: str | None = None,
    ) -> dict[str, Any]:
        """Creates directory trees, configuration files, source definitions, model properties, and SQL skeletons.

        `profile_warehouse` overrides only the adapter written to profiles.yml (e.g. a local DuckDB
        parsing profile when the cloud adapter plugin is not installed). Generated SQL, sources and
        the Stage 4 release profile still target `planner.warehouse`.
        """
        self.workspace_dir.mkdir(parents=True, exist_ok=True)

        models_root = self.workspace_dir / "models"
        staging_dir = models_root / "staging"
        seeds_dir = self.workspace_dir / "seeds"
        tests_dir = self.workspace_dir / "tests"
        macros_dir = self.workspace_dir / "macros"

        active_folder_set = {self.LAYER_FOLDER_MAP.get(m.layer, m.layer.value) for m in planner.models}
        active_folders = sorted(active_folder_set)

        dirs_to_create = [models_root, seeds_dir, tests_dir, macros_dir]
        if planner.sources:
            dirs_to_create.append(staging_dir)
        for folder in active_folders:
            dirs_to_create.append(models_root / folder)

        for d in dirs_to_create:
            d.mkdir(parents=True, exist_ok=True)

        # Build lookup table of declared source tables -> source name
        known_sources: dict[str, str] = {}
        if planner.sources:
            for src in planner.sources:
                for tbl in src.tables:
                    known_sources[tbl.name] = src.name

        # Clean stale models if clean_stale is enabled
        if clean_stale:
            active_models = {m.name for m in planner.models}
            for folder_name in self.LAYER_FOLDER_MAP.values():
                d = models_root / folder_name
                if not d.exists():
                    continue
                for sql_file in d.glob("*.sql"):
                    if sql_file.stem not in active_models:
                        sql_file.unlink(missing_ok=True)
                for prop_file in d.glob("_*_properties.yml"):
                    model_stem = prop_file.name[1 : -len("_properties.yml")]
                    if model_stem not in active_models:
                        prop_file.unlink(missing_ok=True)

        # 1. Scaffold dbt_project.yml cleanly for active layer folders
        dbt_project_content = (
            Template(DBT_PROJECT_TEMPLATE)
            .render(
                project_name=planner.project_name,
                active_folders=active_folders,
            )
            .strip()
        )
        (self.workspace_dir / "dbt_project.yml").write_text(dbt_project_content, encoding="utf-8")

        # 2. Scaffold profiles.yml with file-backed ephemeral sandbox.duckdb or configured warehouse
        sandbox_duckdb_path = (self.workspace_dir.resolve() / "sandbox.duckdb").as_posix()
        profiles_content = (
            Template(PROFILES_TEMPLATE)
            .render(
                project_name=planner.project_name,
                warehouse=(profile_warehouse or planner.warehouse or "duckdb").strip().lower(),
                duckdb_path=sandbox_duckdb_path,
            )
            .strip()
        )
        (self.workspace_dir / "profiles.yml").write_text(profiles_content, encoding="utf-8")

        created_files = [
            str(self.workspace_dir / "dbt_project.yml"),
            str(self.workspace_dir / "profiles.yml"),
        ]

        # 3. Scaffold _sources.yml (pinning database='sandbox' when warehouse is duckdb)
        sources_dir = staging_dir if (staging_dir.exists() or "staging" in active_folder_set) else models_root
        sources_path = sources_dir / "_sources.yml"
        if planner.sources:
            target_db = "sandbox" if (planner.warehouse or "duckdb").lower() == "duckdb" else None
            sources_yaml_content = self.yaml_builder.build_sources_yaml(
                planner.sources,
                target_database=target_db,
            )
            sources_path.write_text(sources_yaml_content, encoding="utf-8")
            created_files.append(str(sources_path))
        else:
            sources_path.unlink(missing_ok=True)

        # 4. Scaffold model properties and TDD skeletons
        for model in planner.models:
            folder_name = self.LAYER_FOLDER_MAP.get(model.layer, model.layer.value)
            target_dir = models_root / folder_name
            target_dir.mkdir(parents=True, exist_ok=True)

            props_yaml = self.yaml_builder.build_model_properties_yaml(model, known_sources=known_sources)
            props_file = target_dir / f"_{model.name}_properties.yml"
            props_file.write_text(props_yaml, encoding="utf-8")
            created_files.append(str(props_file))

            # Scaffold Stage 2 SQL stub so that `dbt parse` can compile the graph and validate unit tests
            sql_file = target_dir / f"{model.name}.sql"
            sql_stub = self._generate_sql_stub(model, known_sources=known_sources)
            sql_file.write_text(sql_stub, encoding="utf-8")
            created_files.append(str(sql_file))

        return {
            "workspace_dir": str(self.workspace_dir),
            "created_files": created_files,
            "models_count": len(planner.models),
        }

    def _format_dependency(self, dep: str, known_sources: dict[str, str] | None = None) -> str:
        """Formats an upstream dependency into a Jinja source() or ref() call.

        - If dep is already formatted like `source(...)` or `ref(...)`, emits `{{ <dep> }}`.
        - If dep contains a dot (e.g. `raw_aws_cur.line_items`), splits on dot into (src_name, tbl_name)
          and emits `{{ source('raw_aws_cur', 'line_items') }}`.
        - If dep matches a declared source table in planner.sources, resolves the source name and emits `{{ source(...) }}`.
        - Otherwise, emits `{{ ref('<dep>') }}`.
        """
        dep = dep.strip()
        if "source(" in dep or "ref(" in dep:
            return f"{{{{ {dep} }}}}"

        if "." in dep:
            parts = [p.strip().strip("'\"") for p in dep.split(".", 1)]
            return f"{{{{ source('{parts[0]}', '{parts[1]}') }}}}"

        if known_sources and dep in known_sources:
            src_name = known_sources[dep]
            return f"{{{{ source('{src_name}', '{dep}') }}}}"

        cleaned_dep = dep.strip("'\"")
        return f"{{{{ ref('{cleaned_dep}') }}}}"

    def _generate_sql_stub(self, model: ModelSpec, known_sources: dict[str, str] | None = None) -> str:
        """Generates minimal valid SQL stub resolving upstream refs/sources for compilation."""
        cols = [c.name for c in model.columns] if model.columns else ["*"]
        select_clause = ", ".join(cols) if cols != ["*"] else "*"

        if model.dependencies:
            primary_dep = model.dependencies[0]
            from_clause = self._format_dependency(primary_dep, known_sources)
        elif model.layer == ModelLayer.STAGING:
            from_clause = "(select 1 as dummy) as stg_dummy"
        else:
            from_clause = "(select 1 as dummy) as dummy"

        return f"-- Stage 2 TDD SQL Skeleton for {model.name}\nSELECT\n    {select_clause}\nFROM {from_clause}\n"
