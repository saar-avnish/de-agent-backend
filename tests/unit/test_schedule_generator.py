"""Schedule-as-Code: cron parsing, guardrails, timezone handling and rendered artifacts (no dbt)."""

from __future__ import annotations

import ast
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest
import yaml

from de_agent.agent.synthesizer.schedule_generator import (
    CronError,
    ScheduleGenerator,
    assert_cost_guardrail,
    describe_cron,
    min_interval_minutes,
    next_runs,
    parse_cron,
    to_utc_cron,
)
from de_agent.contracts.planner_schema import PlannerContract, ScheduleSpec

NOW = datetime(2026, 3, 1, 0, 0, tzinfo=UTC)


def planner(warehouse: str = "duckdb", **schedule: object) -> PlannerContract:
    return PlannerContract.model_validate(
        {
            "project_name": "shop_dw",
            "warehouse": warehouse,
            "domain": "sales",
            "sources": [
                {"name": "raw", "tables": [{"name": "orders", "columns": [{"name": "id", "data_type": "integer"}]}]}
            ],
            "models": [
                {
                    "name": "stg_orders",
                    "layer": "staging",
                    "domain": "sales",
                    "grain": ["id"],
                    "dependencies": ["source('raw', 'orders')"],
                    "columns": [{"name": "id", "data_type": "integer", "data_tests": ["unique"]}],
                }
            ],
            "schedules": [{"name": "nightly", "cron": "0 2 * * *", "timezone": "Asia/Kolkata", **schedule}],
        }
    )


@pytest.mark.parametrize(
    "expr",
    ["* * * * *", "*/2 * * * *", "0,3 * * * *", "*/4 9 * * *"],
)
def test_guardrail_rejects_sub_five_minute_cadence(expr: str) -> None:
    with pytest.raises(CronError, match="5 minutes"):
        assert_cost_guardrail(parse_cron(expr))


def test_guardrail_counts_the_wrap_across_hours() -> None:
    # 00:58 then 01:01 is a 3-minute gap even though the minute list looks sparse.
    assert min_interval_minutes(parse_cron("1,58 * * * *")) == 3
    assert min_interval_minutes(parse_cron("*/5 * * * *")) == 5
    assert min_interval_minutes(parse_cron("0 2 * * *")) >= 24 * 60 - 1


@pytest.mark.parametrize(
    ("expr", "fragment"),
    [("0 2 * *", "5 fields"), ("61 * * * *", "out of range"), ("0 25 * * *", "out of range"), ("x * * * *", "minute")],
)
def test_parse_errors(expr: str, fragment: str) -> None:
    with pytest.raises(CronError, match=fragment):
        parse_cron(expr)


def test_names_steps_and_vixie_day_semantics() -> None:
    cron = parse_cron("15 6 1 JAN-MAR MON")
    assert set(cron.months) == {1, 2, 3}
    # DOM and DOW both restricted -> OR: the 1st of the month, or any Monday.
    runs = next_runs(cron, ZoneInfo("UTC"), count=4, after=NOW)
    assert [r.strftime("%m-%d %a") for r in runs] == ["03-01 Sun", "03-02 Mon", "03-09 Mon", "03-16 Mon"]
    assert parse_cron("0 0 * * 7").days_of_week == parse_cron("0 0 * * SUN").days_of_week


def test_next_runs_in_timezone_and_utc_translation() -> None:
    cron = parse_cron("0 2 * * *")
    zone = ZoneInfo("Asia/Kolkata")
    runs = next_runs(cron, zone, count=5, after=NOW)
    assert len(runs) == 5 and all(r.hour == 2 and r.minute == 0 for r in runs)
    assert describe_cron(cron, "Asia/Kolkata") == "Daily at 02:00 Asia/Kolkata"
    assert to_utc_cron(cron, zone)[0] == "30 20 * * *"
    weekdays = parse_cron("0 9 * * MON-FRI")
    assert describe_cron(weekdays, "Asia/Kolkata").startswith("Weekdays at 09:00")
    assert to_utc_cron(weekdays, zone)[0] == "30 3 * * MON-FRI"


def test_never_firing_schedule_is_invalid() -> None:
    result = ScheduleGenerator().validate(ScheduleSpec(name="leap", cron="0 0 30 2 *"), now=NOW)
    assert result.valid is False and "never" in (result.error or "")


def test_unknown_timezone_is_invalid() -> None:
    result = ScheduleGenerator().validate(ScheduleSpec(name="x", cron="0 2 * * *", timezone="Mars/Olympus"))
    assert result.valid is False


@pytest.mark.parametrize(
    "bad",
    [{"dbt_selector": "a; rm -rf /"}, {"timezone": "UTC'); import os"}, {"alert_channels": ["x y"]}, {"retries": 6}],
)
def test_spec_rejects_injection_and_out_of_range(bad: dict) -> None:
    with pytest.raises(ValueError):
        ScheduleSpec.model_validate({"name": "nightly", "cron": "0 2 * * *", **bad})


def test_duplicate_schedule_names_rejected() -> None:
    raw = planner().model_dump(mode="json")
    raw["schedules"] = raw["schedules"] * 2
    with pytest.raises(ValueError, match="nightly"):
        PlannerContract.model_validate(raw)


@pytest.mark.parametrize("warehouse", ["duckdb", "bigquery", "snowflake"])
def test_rendered_airflow_dag_and_workflow(warehouse: str) -> None:
    files = ScheduleGenerator().generate(planner(warehouse, orchestrator="both", max_active_runs=2))
    dag = files["dags/shop_dw_nightly_dag.py"]
    ast.parse(dag)
    assert "catchup=False" in dag and "max_active_runs=2" in dag
    assert "password" not in dag.lower() and "secrets." not in dag

    workflow = yaml.safe_load(files[".github/workflows/shop_dw_nightly.yml"])
    assert workflow["on"]["schedule"] == [{"cron": "30 20 * * *"}]
    assert workflow["concurrency"]["cancel-in-progress"] is False


def test_orchestrator_selection_and_preview_tolerates_draft_planners() -> None:
    generator = ScheduleGenerator()
    assert list(generator.generate(planner(orchestrator="airflow"))) == ["dags/shop_dw_nightly_dag.py"]
    assert list(generator.generate(planner(orchestrator="github_actions"))) == [".github/workflows/shop_dw_nightly.yml"]

    preview = generator.preview({"name": "n", "cron": "0 3 * * *"}, {"project_name": "draft_proj", "models": "oops"})
    assert preview["valid"] is True
    assert list(preview["generated_files"]) == ["dags/draft_proj_n_dag.py"]

    invalid = generator.preview({"name": "n"})
    assert invalid["valid"] is False and "cron" in invalid["error"]
