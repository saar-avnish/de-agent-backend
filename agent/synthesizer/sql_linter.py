from __future__ import annotations
import re
from typing import Dict, List, Optional
from pydantic import BaseModel, Field
import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError
from backend.contracts.planner_schema import ModelLayer


class SqlLintViolation(BaseModel):
    model_name: str
    layer: str
    rule: str  # "SYNTAX_ERROR" or "NO_SELECT_STAR"
    message: str


class SqlLintReport(BaseModel):
    passed: bool
    target_dialect: str
    models_checked: int
    violations: List[SqlLintViolation] = Field(default_factory=list)
    transpiled_sql: Dict[str, str] = Field(default_factory=dict)


class SqlLinter:
    """SQLGlot AST linter and transpiler enforcing dialect validity and prohibiting SELECT * in gold/platinum models."""

    SUPPORTED_DIALECTS = {"duckdb", "bigquery", "snowflake"}
    STRICT_LAYERS = {ModelLayer.GOLD.value, ModelLayer.PLATINUM.value, ModelLayer.MART.value}

    JINJA_CONFIG_PATTERN = re.compile(r"\{\{\s*config\([^}]*\)\s*\}\}", re.DOTALL)
    JINJA_SOURCE_PATTERN = re.compile(
        r"\{\{\s*source\(\s*['\"]([a-zA-Z0-9_]+)['\"]\s*,\s*['\"]([a-zA-Z0-9_]+)['\"]\s*\)\s*\}\}"
    )
    JINJA_REF_PATTERN = re.compile(
        r"\{\{\s*ref\(\s*['\"]([a-zA-Z0-9_]+)['\"]\s*\)\s*\}\}"
    )
    JINJA_BLOCK_PATTERN = re.compile(r"\{%-?.*?-?%\}", re.DOTALL)

    def normalize_dialect(self, target_dialect: str) -> str:
        d = (target_dialect or "duckdb").strip().lower()
        return d if d in self.SUPPORTED_DIALECTS else "duckdb"

    def preprocess_dbt_jinja(self, sql: str) -> str:
        """Converts dbt Jinja ref()/source() macros into valid identifier placeholders prior to AST parsing."""
        cleaned = self.JINJA_CONFIG_PATTERN.sub("", sql)
        cleaned = self.JINJA_BLOCK_PATTERN.sub("", cleaned)
        cleaned = self.JINJA_SOURCE_PATTERN.sub(r"\1.\2", cleaned)
        cleaned = self.JINJA_REF_PATTERN.sub(r"__ref_\1", cleaned)
        return cleaned.strip()

    def lint_model(
        self,
        model_name: str,
        sql: str,
        layer: str,
        target_dialect: str = "duckdb",
    ) -> tuple[List[SqlLintViolation], Optional[str]]:
        dialect = self.normalize_dialect(target_dialect)
        layer_lower = (layer or "").strip().lower()
        violations: List[SqlLintViolation] = []

        parse_input = self.preprocess_dbt_jinja(sql)
        if not parse_input:
            violations.append(
                SqlLintViolation(
                    model_name=model_name,
                    layer=layer_lower,
                    rule="SYNTAX_ERROR",
                    message=f"Model '{model_name}' SQL is empty after stripping Jinja blocks.",
                )
            )
            return violations, None

        try:
            parsed_statements = sqlglot.parse(parse_input, read=dialect)
        except ParseError as pe:
            violations.append(
                SqlLintViolation(
                    model_name=model_name,
                    layer=layer_lower,
                    rule="SYNTAX_ERROR",
                    message=f"SQLGlot syntax error ({dialect}) in '{model_name}': {str(pe)}",
                )
            )
            return violations, None

        if not parsed_statements or any(stmt is None for stmt in parsed_statements):
            violations.append(
                SqlLintViolation(
                    model_name=model_name,
                    layer=layer_lower,
                    rule="SYNTAX_ERROR",
                    message=f"SQLGlot failed to parse AST statement in '{model_name}'.",
                )
            )
            return violations, None

        # Check AST for SELECT * / SELECT tbl.* inside strict layers (gold, platinum, mart)
        if layer_lower in self.STRICT_LAYERS:
            for stmt in parsed_statements:
                if stmt is None:
                    continue
                for select_node in stmt.find_all(exp.Select):
                    for proj in select_node.expressions:
                        if isinstance(proj, exp.Star) or (
                            isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star)
                        ):
                            violations.append(
                                SqlLintViolation(
                                    model_name=model_name,
                                    layer=layer_lower,
                                    rule="NO_SELECT_STAR",
                                    message=(
                                        f"Wildcard 'SELECT *' is prohibited in {layer_lower} model '{model_name}'. "
                                        f"Explicitly project contract columns."
                                    ),
                                )
                            )
                            break

        # Transpile to target warehouse dialect
        transpiled_chunks = [
            stmt.sql(dialect=dialect, pretty=True)
            for stmt in parsed_statements
            if stmt is not None
        ]
        return violations, ";\n".join(transpiled_chunks)

    def lint_models(
        self,
        model_sql_map: Dict[str, str],
        model_layer_map: Dict[str, str],
        target_dialect: str = "duckdb",
    ) -> SqlLintReport:
        dialect = self.normalize_dialect(target_dialect)
        all_violations: List[SqlLintViolation] = []
        transpiled: Dict[str, str] = {}

        for model_name, sql in model_sql_map.items():
            layer = model_layer_map.get(model_name, "staging")
            violations, compiled_sql = self.lint_model(
                model_name=model_name,
                sql=sql,
                layer=layer,
                target_dialect=dialect,
            )
            all_violations.extend(violations)
            if compiled_sql:
                transpiled[model_name] = compiled_sql

        return SqlLintReport(
            passed=len(all_violations) == 0,
            target_dialect=dialect,
            models_checked=len(model_sql_map),
            violations=all_violations,
            transpiled_sql=transpiled,
        )
