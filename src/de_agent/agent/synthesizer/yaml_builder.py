from __future__ import annotations

from typing import Any

import yaml

from de_agent.agent.synthesizer.materialization_strategy import MaterializationRouter
from de_agent.contracts.planner_schema import (
    ModelSpec,
    SourceSpec,
)


class IndentedDumper(yaml.SafeDumper):
    def increase_indent(self, flow=False, indentless=False):
        return super().increase_indent(flow, False)


class YamlBuilder:
    """GoF Builder / Factory constructing standardized dbt 1.8+ YAML specifications."""

    def __init__(self, router: MaterializationRouter | None = None):
        self.router = router or MaterializationRouter()

    def build_sources_yaml(
        self,
        sources: list[SourceSpec],
        target_database: str | None = None,
    ) -> str:
        """Constructs _sources.yml definition for staging layer raw inputs."""
        sources_list: list[dict[str, Any]] = []

        for src in sources:
            src_entry: dict[str, Any] = {
                "name": src.name,
                "description": src.description or f"Raw source {src.name} ingested for analytics.",
            }
            if src.schema_name:
                src_entry["schema"] = src.schema_name
            resolved_db = target_database or src.database
            if resolved_db:
                src_entry["database"] = resolved_db

            tables_list: list[dict[str, Any]] = []
            for tbl in src.tables:
                tbl_entry: dict[str, Any] = {
                    "name": tbl.name,
                    "description": tbl.description or f"Source table {tbl.name}",
                }
                if tbl.columns:
                    col_entries: list[dict[str, Any]] = []
                    for col in tbl.columns:
                        col_dict: dict[str, Any] = {
                            "name": col.name,
                            "data_type": col.data_type,
                        }
                        if col.description:
                            col_dict["description"] = col.description
                        if col.is_pii:
                            col_dict["meta"] = {
                                "is_pii": True,
                                "pii_type": col.pii_type or "UNSPECIFIED",
                            }
                        if col.data_tests:
                            col_dict["data_tests"] = col.data_tests
                        col_entries.append(col_dict)
                    tbl_entry["columns"] = col_entries
                tables_list.append(tbl_entry)

            src_entry["tables"] = tables_list
            sources_list.append(src_entry)

        payload = {"version": 2, "sources": sources_list}
        return yaml.dump(payload, Dumper=IndentedDumper, sort_keys=False, default_flow_style=False)

    def build_model_properties_yaml(self, model: ModelSpec, known_sources: dict[str, str] | None = None) -> str:
        """Constructs model documentation, column contracts, data_tests, and dbt 1.8+ unit_tests."""
        strategy = self.router.resolve_strategy(model)
        config = strategy.get_config(model)

        # Build column contracts and data tests
        columns_data: list[dict[str, Any]] = []
        for col in model.columns:
            col_dict: dict[str, Any] = {
                "name": col.name,
                "data_type": col.data_type,
            }
            if col.description:
                col_dict["description"] = col.description
            if col.is_pii:
                col_dict["meta"] = {
                    "is_pii": True,
                    "pii_type": col.pii_type or "UNSPECIFIED",
                }
            if col.data_tests:
                col_dict["data_tests"] = col.data_tests
            columns_data.append(col_dict)

        model_entry: dict[str, Any] = {
            "name": model.name,
            "description": f"Kimball {model.layer.value} model '{model.name}' serving domain '{model.domain}'.",
            "config": config,
            "columns": columns_data,
        }

        payload: dict[str, Any] = {
            "version": 2,
            "models": [model_entry],
        }

        # Build dbt 1.8+ native unit tests if fixtures are present
        if model.tdd_fixtures:
            unit_tests_list: list[dict[str, Any]] = []
            for fix in model.tdd_fixtures:
                given_list: list[dict[str, Any]] = []
                for g in fix.given:
                    inp = g.input.strip()
                    # Resolve dotted input e.g. "raw_aws_cur.line_items" -> source('raw_aws_cur', 'line_items')
                    if "." in inp and not inp.startswith("source(") and not inp.startswith("ref("):
                        parts = [p.strip().strip("'\"") for p in inp.split(".", 1)]
                        formatted_input = f"source('{parts[0]}', '{parts[1]}')"
                    elif known_sources and inp in known_sources:
                        formatted_input = f"source('{known_sources[inp]}', '{inp}')"
                    else:
                        formatted_input = inp

                    given_list.append({"input": formatted_input, "rows": g.rows})

                ut_entry: dict[str, Any] = {
                    "name": fix.test_name,
                    "model": model.name,
                    "given": given_list,
                    "expect": {"rows": fix.expect.rows},
                }
                if fix.description:
                    ut_entry["description"] = fix.description
                unit_tests_list.append(ut_entry)

            payload["unit_tests"] = unit_tests_list

        return yaml.dump(payload, Dumper=IndentedDumper, sort_keys=False, default_flow_style=False)
