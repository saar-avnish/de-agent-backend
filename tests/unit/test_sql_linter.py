import pytest

from de_agent.agent import SqlLinter


@pytest.fixture
def linter() -> SqlLinter:
    return SqlLinter()


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("BigQuery", "bigquery"),
        (" SNOWFLAKE ", "snowflake"),
        ("duckdb", "duckdb"),
        ("oracle", "duckdb"),
        ("", "duckdb"),
    ],
)
def test_normalize_dialect(linter: SqlLinter, raw: str, expected: str) -> None:
    assert linter.normalize_dialect(raw) == expected


def test_preprocess_replaces_dbt_jinja(linter: SqlLinter) -> None:
    sql = "{{ config(materialized='table') }}\nSELECT id FROM {{ source('raw', 'orders') }} JOIN {{ ref('dim_x') }}"
    cleaned = linter.preprocess_dbt_jinja(sql)
    assert "{{" not in cleaned
    assert "config(" not in cleaned


@pytest.mark.parametrize("layer", ["gold", "platinum", "mart"])
def test_select_star_blocked_in_strict_layers(linter: SqlLinter, layer: str) -> None:
    violations = linter.lint_model("m", "SELECT * FROM {{ ref('stg_x') }}", layer)
    assert [v.rule for v in violations] == ["NO_SELECT_STAR"]


def test_qualified_star_blocked_but_count_star_allowed(linter: SqlLinter) -> None:
    assert linter.lint_model("m", "SELECT t.* FROM {{ ref('x') }} t", "gold")
    assert linter.lint_model("m", "SELECT COUNT(*) AS n FROM {{ ref('x') }}", "gold") == []


def test_select_star_allowed_in_staging(linter: SqlLinter) -> None:
    assert linter.lint_model("m", "SELECT * FROM {{ source('raw', 'orders') }}", "staging") == []


@pytest.mark.parametrize(
    "sql",
    ["", "   ", "SELECT id FROM (SELECT 1 AS id", "SELECT id FROM WHERE id = 1", "DELETE FROM x"],
)
def test_structural_errors_are_syntax_violations(linter: SqlLinter, sql: str) -> None:
    violations = linter.lint_model("m", sql, "silver")
    assert violations
    assert all(v.rule == "SYNTAX_ERROR" for v in violations)


def test_lint_models_report(linter: SqlLinter) -> None:
    report = linter.lint_models(
        {"good": "WITH a AS (SELECT 1 AS id) SELECT id FROM a", "bad": "SELECT * FROM {{ ref('good') }}"},
        {"good": "silver", "bad": "gold"},
        target_dialect="snowflake",
    )
    assert report.passed is False
    assert report.target_dialect == "snowflake"
    assert report.models_checked == 2
    assert [v.model_name for v in report.violations] == ["bad"]
