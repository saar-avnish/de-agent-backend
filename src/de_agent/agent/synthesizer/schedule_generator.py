"""Schedule-as-Code: pure-Python cron validation and Airflow / GitHub Actions artifact generation.

Standard library only (``datetime`` + ``zoneinfo``); no third-party cron libraries.

* ``parse_cron`` understands the classic 5-field syntax: ``*``, ``*/n``, ``a``, ``a-b``, ``a-b/n``,
  ``a/n``, comma lists, month names (JAN-DEC) and weekday names (SUN-SAT, 7 = Sunday). Day-of-month
  and day-of-week follow Vixie-cron semantics (OR when both are restricted).
* A **cost guardrail** rejects cadences that can fire more often than every 5 minutes.
* ``ScheduleGenerator.generate`` renders ``dags/<project>_<name>_dag.py`` (Airflow 2.x, ``ast``-valid)
  and ``.github/workflows/<project>_<name>.yml`` from ``PlannerContract.schedules``.
"""

from __future__ import annotations

import calendar
import itertools
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta, tzinfo
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, Field, ValidationError

from de_agent.agent.synthesizer.project_scaffolder import ProjectScaffolder
from de_agent.contracts.planner_schema import IDENTIFIER_REGEX, ModelLayer, PlannerContract, ScheduleSpec

MIN_INTERVAL_MINUTES = 5
PREVIEW_RUNS = 5
_SEARCH_DAYS = 366 * 5  # long enough for Feb-29-only schedules

MONTH_NAMES = {name.upper(): i for i, name in enumerate(calendar.month_abbr) if name}
DOW_NAMES = {"SUN": 0, "MON": 1, "TUE": 2, "WED": 3, "THU": 4, "FRI": 5, "SAT": 6}
DOW_LABELS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]

# Medallion build order for layer-by-layer DAG tasks (legacy aliases slot in beside their peers).
LAYER_BUILD_ORDER = [
    ModelLayer.BRONZE,
    ModelLayer.STAGING,
    ModelLayer.SILVER,
    ModelLayer.INTERMEDIATE,
    ModelLayer.GOLD,
    ModelLayer.MART,
    ModelLayer.PLATINUM,
]

WAREHOUSE_ADAPTERS = {"duckdb": "dbt-duckdb", "bigquery": "dbt-bigquery", "snowflake": "dbt-snowflake"}


class CronError(ValueError):
    """Raised for malformed cron expressions or guardrail violations."""


# ---------------------------------------------------------------------- cron parsing


@dataclass(frozen=True)
class CronExpression:
    expression: str
    fields: tuple[str, str, str, str, str]
    minutes: tuple[int, ...]
    hours: tuple[int, ...]
    days_of_month: frozenset[int]
    months: frozenset[int]
    days_of_week: frozenset[int]  # 0 = Sunday

    @property
    def dom_restricted(self) -> bool:
        return not self.fields[2].startswith("*")

    @property
    def dow_restricted(self) -> bool:
        return not self.fields[4].startswith("*")

    def matches_day(self, day: date) -> bool:
        if day.month not in self.months:
            return False
        dom_ok = day.day in self.days_of_month
        dow_ok = (day.weekday() + 1) % 7 in self.days_of_week
        if self.dom_restricted and self.dow_restricted:
            return dom_ok or dow_ok
        return dom_ok and dow_ok


_FIELD_SPECS: tuple[tuple[str, int, int, dict[str, int]], ...] = (
    ("minute", 0, 59, {}),
    ("hour", 0, 23, {}),
    ("day-of-month", 1, 31, {}),
    ("month", 1, 12, MONTH_NAMES),
    ("day-of-week", 0, 7, DOW_NAMES),
)


def _parse_value(token: str, label: str, names: dict[str, int]) -> int:
    upper = token.upper()
    if upper in names:
        return names[upper]
    if not token.isdigit():
        raise CronError(f"Invalid {label} value '{token}'.")
    return int(token)


def _parse_field(text: str, label: str, lo: int, hi: int, names: dict[str, int]) -> set[int]:
    values: set[int] = set()
    for item in text.split(","):
        if not item:
            raise CronError(f"Empty list item in {label} field '{text}'.")
        base, _, step_text = item.partition("/")
        step = 1
        if step_text:
            if not step_text.isdigit() or int(step_text) == 0:
                raise CronError(f"Invalid step '/{step_text}' in {label} field.")
            step = int(step_text)
        if base == "*":
            start, end = lo, hi
        elif "-" in base:
            a, _, b = base.partition("-")
            start, end = _parse_value(a, label, names), _parse_value(b, label, names)
            if start > end:
                raise CronError(f"Descending range '{base}' in {label} field.")
        else:
            start = _parse_value(base, label, names)
            end = hi if step_text else start
        if start < lo or end > hi:
            raise CronError(f"{label.capitalize()} value out of range in '{item}' (allowed {lo}-{hi}).")
        values.update(range(start, end + 1, step))
    return values


def parse_cron(expression: str) -> CronExpression:
    """Parses a 5-field cron expression. Raises ``CronError`` with a human-readable reason."""
    parts = (expression or "").split()
    if len(parts) != 5:
        raise CronError(
            f"Cron must have exactly 5 fields (minute hour day-of-month month day-of-week); got {len(parts)}."
        )
    parsed = [
        _parse_field(text, label, lo, hi, names)
        for text, (label, lo, hi, names) in zip(parts, _FIELD_SPECS, strict=True)
    ]
    dow = {0 if d == 7 else d for d in parsed[4]}
    return CronExpression(
        expression=" ".join(parts),
        fields=(parts[0], parts[1], parts[2], parts[3], parts[4]),
        minutes=tuple(sorted(parsed[0])),
        hours=tuple(sorted(parsed[1])),
        days_of_month=frozenset(parsed[2]),
        months=frozenset(parsed[3]),
        days_of_week=frozenset(dow),
    )


def min_interval_minutes(cron: CronExpression) -> int:
    """Smallest gap between two consecutive firings (conservative: assumes consecutive days may match)."""
    minutes, hours = cron.minutes, set(cron.hours)
    gaps = [b - a for a, b in itertools.pairwise(minutes)]
    consecutive_hours = any(((h + 1) % 24) in hours for h in hours)
    if consecutive_hours:
        gaps.append(60 - minutes[-1] + minutes[0])
    return min(gaps) if gaps else 24 * 60


def assert_cost_guardrail(cron: CronExpression) -> None:
    gap = min_interval_minutes(cron)
    if gap < MIN_INTERVAL_MINUTES:
        raise CronError(
            f"Cron '{cron.expression}' can run every {gap} minute{'s' if gap != 1 else ''}; the minimum allowed "
            f"cadence is {MIN_INTERVAL_MINUTES} minutes (warehouse cost guardrail)."
        )


# ---------------------------------------------------------------------- timezones & next runs


def _tz_database_available() -> bool:
    try:
        ZoneInfo("America/New_York")
        return True
    except (ZoneInfoNotFoundError, ValueError):
        return False


def resolve_timezone(name: str) -> tuple[tzinfo, str | None]:
    """Returns (tzinfo, warning). Falls back to UTC only when the host has no tz database at all."""
    key = (name or "UTC").strip() or "UTC"
    try:
        return ZoneInfo(key), None
    except (ZoneInfoNotFoundError, ValueError) as ex:
        if key.upper() == "UTC" or not _tz_database_available():
            return UTC, (
                f"IANA timezone database unavailable on this host; '{key}' previewed as UTC "
                "(install the 'tzdata' package)."
            )
        raise CronError(f"Unknown IANA timezone '{key}'.") from ex


def next_runs(
    cron: CronExpression, zone: tzinfo, count: int = PREVIEW_RUNS, after: datetime | None = None
) -> list[datetime]:
    """Next ``count`` firing times (timezone-aware, in ``zone``), skipping wall-clock times lost to DST."""
    start = (after or datetime.now(UTC)).astimezone(zone).replace(second=0, microsecond=0) + timedelta(minutes=1)
    day = start.date()
    found: list[datetime] = []
    for _ in range(_SEARCH_DAYS):
        if cron.matches_day(day):
            for hour in cron.hours:
                for minute in cron.minutes:
                    naive = datetime(day.year, day.month, day.day, hour, minute)
                    local = naive.replace(tzinfo=zone)
                    if local.astimezone(UTC).astimezone(zone).replace(tzinfo=None) != naive:
                        continue  # nonexistent local time (spring-forward gap)
                    if local < start:
                        continue
                    found.append(local)
                    if len(found) == count:
                        return found
        day += timedelta(days=1)
    return found


# ---------------------------------------------------------------------- human summaries


def _hhmm(hour: int, minute: int) -> str:
    return f"{hour:02d}:{minute:02d}"


def describe_cron(cron: CronExpression, timezone_name: str) -> str:
    m, h, dom, mon, dow = cron.fields
    tz = timezone_name or "UTC"
    single_minute = len(cron.minutes) == 1
    times = ", ".join(_hhmm(hh, mm) for hh in cron.hours for mm in cron.minutes)
    days_star = dom == "*" and mon == "*"

    if m.startswith("*/") and h == "*" and days_star and dow == "*":
        return f"Every {m[2:]} minutes {tz}"
    if single_minute and h == "*" and days_star and dow == "*":
        return f"Hourly at :{cron.minutes[0]:02d} {tz}"
    if single_minute and h.startswith("*/") and days_star and dow == "*":
        return f"Every {h[2:]} hours at :{cron.minutes[0]:02d} {tz}"
    if "*" in m or "*" in h or len(cron.hours) * len(cron.minutes) > 4:
        return f"Custom schedule ({cron.expression}) {tz}"
    if days_star and dow == "*":
        return f"Daily at {times} {tz}"
    if days_star and cron.dow_restricted:
        if cron.days_of_week == frozenset({1, 2, 3, 4, 5}):
            return f"Weekdays at {times} {tz}"
        labels = ", ".join(DOW_LABELS[d] for d in sorted(cron.days_of_week))
        return f"Weekly on {labels} at {times} {tz}"
    if cron.dom_restricted and mon == "*" and dow == "*" and len(cron.days_of_month) == 1:
        (day,) = cron.days_of_month
        return f"Monthly on day {day} at {times} {tz}"
    return f"Custom schedule ({cron.expression}) {tz}"


# ---------------------------------------------------------------------- UTC translation (GitHub Actions)


def to_utc_cron(cron: CronExpression, zone: tzinfo, at: datetime | None = None) -> tuple[str, str]:
    """Translates a local cron to UTC for GitHub Actions (which only evaluates UTC).

    Returns (utc_cron, note). Exact for explicit minute/hour lists with unrestricted days (shifting
    weekdays when the offset crosses midnight) and for hourly cadences. Other shapes are kept as-is
    with a note. The offset is the zone's offset at generation time; DST changes are not tracked.
    """
    moment = at or datetime.now(UTC)
    offset = zone.utcoffset(moment.astimezone(zone)) or timedelta(0)
    offset_min = int(offset.total_seconds() // 60)
    m, h, dom, mon, dow = cron.fields
    if offset_min == 0:
        return cron.expression, "UTC"
    sign = "+" if offset_min >= 0 else "-"
    label = f"UTC{sign}{abs(offset_min) // 60:02d}:{abs(offset_min) % 60:02d}"
    fallback = (cron.expression, f"{label}; kept as-is (GitHub Actions evaluates this cron in UTC)")

    if h == "*" and dom == "*" and mon == "*" and dow == "*" and m.replace(",", "").isdigit():
        # Hourly cadence: only the minute moves (e.g. UTC+05:30 shifts :00 to :30).
        shifted = sorted({(mm - offset_min) % 60 for mm in cron.minutes})
        return f"{','.join(map(str, shifted))} * * * *", label
    explicit = all(ch.isdigit() or ch in ",-" for ch in m + h)
    if not explicit or dom != "*" or mon != "*":
        return fallback

    pairs = {
        ((hh * 60 + mm - offset_min) // 1440, ((hh * 60 + mm - offset_min) % 1440))
        for hh in cron.hours
        for mm in cron.minutes
    }
    shifts = {s for s, _ in pairs}
    if len(shifts) != 1:
        return fallback
    (day_shift,) = shifts
    new_hours = sorted({t // 60 for _, t in pairs})
    new_minutes = sorted({t % 60 for _, t in pairs})
    if len(new_hours) * len(new_minutes) != len(pairs):
        return fallback  # not a clean hours x minutes grid after shifting
    new_dow = dow
    if cron.dow_restricted and day_shift:
        new_dow = ",".join(str((d + day_shift) % 7) for d in sorted(cron.days_of_week))
    return (f"{','.join(map(str, new_minutes))} {','.join(map(str, new_hours))} * * {new_dow}", label)


# ---------------------------------------------------------------------- validation result


class ScheduleValidation(BaseModel):
    name: str
    orchestrator: str
    cron: str
    timezone: str
    valid: bool
    error: str | None = None
    warnings: list[str] = Field(default_factory=list)
    human_summary: str = ""
    next_runs: list[str] = Field(default_factory=list)
    utc_cron: str | None = None
    utc_note: str | None = None
    dbt_selector: str = ""
    retries: int = 0
    max_active_runs: int = 1
    enabled: bool = True


# ---------------------------------------------------------------------- generator


def _gh(expr: str) -> str:
    """A GitHub Actions expression, e.g. ``_gh('secrets.X')`` -> ``${{ secrets.X }}``."""
    return "${{ " + expr + " }}"


class ScheduleGenerator:
    """Validates schedules and renders orchestration artifacts for a planner."""

    def validate(
        self, schedule: ScheduleSpec, now: datetime | None = None, runs: int = PREVIEW_RUNS
    ) -> ScheduleValidation:
        result = ScheduleValidation(
            name=schedule.name,
            orchestrator=schedule.orchestrator,
            cron=schedule.cron,
            timezone=schedule.timezone,
            valid=False,
            dbt_selector=schedule.dbt_selector,
            retries=schedule.retries,
            max_active_runs=schedule.max_active_runs,
            enabled=schedule.enabled,
        )
        try:
            cron = parse_cron(schedule.cron)
            assert_cost_guardrail(cron)
            zone, warning = resolve_timezone(schedule.timezone)
            if warning:
                result.warnings.append(warning)
            upcoming = next_runs(cron, zone, count=runs, after=now)
            if not upcoming:
                raise CronError(f"Cron '{cron.expression}' never fires (impossible date).")
            result.next_runs = [d.isoformat() for d in upcoming]
            result.human_summary = describe_cron(cron, schedule.timezone)
            result.utc_cron, result.utc_note = to_utc_cron(cron, zone, at=now)
            result.valid = True
        except CronError as ex:
            result.error = str(ex)
        return result

    def validate_all(self, planner: PlannerContract, now: datetime | None = None) -> list[ScheduleValidation]:
        return [self.validate(s, now=now) for s in planner.schedules]

    def generate(self, planner: PlannerContract, now: datetime | None = None) -> dict[str, str]:
        """Renders every valid schedule; invalid ones are skipped (Stage 1 already rejected them)."""
        layers = self.ordered_layer_folders(planner)
        files: dict[str, str] = {}
        for schedule in planner.schedules:
            validation = self.validate(schedule, now=now)
            if not validation.valid:
                continue
            files.update(
                self.render_files(
                    schedule,
                    validation,
                    project_name=planner.project_name,
                    warehouse=(planner.warehouse or "duckdb").strip().lower(),
                    domain=(planner.domain or "").strip().lower(),
                    layer_folders=layers,
                )
            )
        return dict(sorted(files.items()))

    def preview(
        self, schedule: dict[str, Any], planner: dict[str, Any] | None = None, now: datetime | None = None
    ) -> dict[str, Any]:
        """Validates one draft schedule and renders its files, tolerating an incomplete planner draft.

        Returns ``{valid, error, human_summary, next_runs, validation, generated_files}``; never raises
        for user input, so editors can call it on every keystroke.
        """
        try:
            spec = ScheduleSpec.model_validate(schedule or {})
        except ValidationError as ex:
            errors = ex.errors()
            where = ".".join(str(p) for p in errors[0]["loc"]) if errors else ""
            message = str(errors[0]["msg"]) if errors else str(ex)
            return {
                "valid": False,
                "error": f"{where}: {message}" if where else message,
                "human_summary": "",
                "next_runs": [],
                "validation": None,
                "generated_files": {},
            }

        validation = self.validate(spec, now=now)
        files: dict[str, str] = {}
        if validation.valid:
            project_name, warehouse, domain, layers = self._preview_context(planner or {})
            files = self.render_files(spec, validation, project_name, warehouse, domain, layers)
        return {
            "valid": validation.valid,
            "error": validation.error,
            "human_summary": validation.human_summary,
            "next_runs": validation.next_runs,
            "validation": validation.model_dump(),
            "generated_files": dict(sorted(files.items())),
        }

    @classmethod
    def _preview_context(cls, raw: dict[str, Any]) -> tuple[str, str, str, list[str]]:
        try:
            planner = PlannerContract.model_validate({**raw, "schedules": []})
        except ValidationError:
            name = str(raw.get("project_name") or "")
            project_name = name if re.match(IDENTIFIER_REGEX, name) else "dbt_project"
            warehouse = str(raw.get("warehouse") or "duckdb").strip().lower()
            if warehouse not in {"duckdb", "bigquery", "snowflake"}:
                warehouse = "duckdb"
            domain = str(raw.get("domain") or "").strip().lower()
            return project_name, warehouse, domain if re.match(IDENTIFIER_REGEX, domain) else "", []
        return (
            planner.project_name,
            (planner.warehouse or "duckdb").strip().lower(),
            (planner.domain or "").strip().lower(),
            cls.ordered_layer_folders(planner),
        )

    @staticmethod
    def ordered_layer_folders(planner: PlannerContract) -> list[str]:
        present = {m.layer for m in planner.models}
        return [ProjectScaffolder.LAYER_FOLDER_MAP[layer] for layer in LAYER_BUILD_ORDER if layer in present]

    def render_files(
        self,
        schedule: ScheduleSpec,
        validation: ScheduleValidation,
        project_name: str,
        warehouse: str,
        domain: str,
        layer_folders: list[str],
    ) -> dict[str, str]:
        files: dict[str, str] = {}
        if schedule.orchestrator in {"airflow", "both"}:
            files[f"dags/{project_name}_{schedule.name}_dag.py"] = self.render_airflow_dag(
                schedule, validation, project_name, warehouse, domain, layer_folders
            )
        if schedule.orchestrator in {"github_actions", "both"}:
            files[f".github/workflows/{project_name}_{schedule.name}.yml"] = self.render_github_workflow(
                schedule, validation, project_name, warehouse, layer_folders
            )
        return files

    # ------------------------------------------------------------------ Airflow

    @staticmethod
    def _build_steps(schedule: ScheduleSpec, layer_folders: list[str]) -> list[tuple[str, str]]:
        """(task_suffix, dbt select args) in execution order."""
        if schedule.dbt_selector:
            return [("selected", f"--select {schedule.dbt_selector}")]
        if not layer_folders:
            return [("all", "")]
        return [(folder, f"--select path:models/{folder}") for folder in layer_folders]

    def render_airflow_dag(
        self,
        schedule: ScheduleSpec,
        validation: ScheduleValidation,
        project_name: str,
        warehouse: str,
        domain: str,
        layer_folders: list[str],
    ) -> str:
        dag_id = f"{project_name}_{schedule.name}"
        tags = ["de-agent", *(t for t in (domain, warehouse) if t)]
        full_refresh = " --full-refresh" if schedule.full_refresh else ""
        default_args = [
            '    "owner": "de-agent",',
            f'    "retries": {schedule.retries},',
            f'    "retry_delay": timedelta(minutes={schedule.retry_delay_minutes}),',
            f'    "execution_timeout": timedelta(minutes={schedule.timeout_minutes}),',
            '    "on_failure_callback": _notify_failure,',
        ]
        if schedule.sla_minutes:
            default_args.append(f'    "sla": timedelta(minutes={schedule.sla_minutes}),')

        tasks: list[str] = []
        chain: list[str] = []
        if schedule.run_source_freshness:
            tasks.append(self._bash_task("dbt_source_freshness", 'f"{DBT} source freshness --target $DBT_TARGET"'))
            chain.append("dbt_source_freshness")
        for suffix, select in self._build_steps(schedule, layer_folders):
            task_id = f"dbt_build_{suffix}"
            select_part = f" {select}" if select else ""
            command = f'f"{{DBT}} build{select_part} --target $DBT_TARGET{{FULL_REFRESH}}"'
            tasks.append(self._bash_task(task_id, command))
            chain.append(task_id)
        tasks.append(self._bash_task("dbt_docs_generate", 'f"{DBT} docs generate --target $DBT_TARGET"'))
        chain.append("dbt_docs_generate")

        lines = [
            f'"""Airflow 2.x DAG for `{project_name}` generated by de-agent Schedule-as-Code.',
            "",
            f"Schedule: {validation.human_summary or schedule.cron}",
            "Regenerate from planner.json instead of editing by hand. Connection settings and secrets are",
            "read from the environment (DBT_TARGET, DBT_PROJECT_DIR, DBT_PROFILES_DIR and the env vars used",
            "by profiles.yml); nothing sensitive is stored in this file.",
            '"""',
            "",
            "from __future__ import annotations",
            "",
            "import os",
            "from datetime import timedelta",
            "",
            "import pendulum",
            "from airflow import DAG",
            "from airflow.operators.bash import BashOperator",
            "",
            f"PROJECT_NAME = {project_name!r}",
            f"ALERT_CHANNELS: list[str] = {list(schedule.alert_channels)!r}",
            f'DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt/{project_name}")',
            'DBT_PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", DBT_PROJECT_DIR)',
            'DBT_ENV = {"DBT_TARGET": os.environ.get("DBT_TARGET", "prod"), "DBT_PROFILES_DIR": DBT_PROFILES_DIR}',
            'DBT = f"cd {DBT_PROJECT_DIR} && dbt"',
            f"FULL_REFRESH = {full_refresh!r}",
            "",
            "",
            "def _notify_failure(context: dict) -> None:",
            '    """Failure hook: route alerts for the failed task to ALERT_CHANNELS (wire Slack/email here)."""',
            '    task_instance = context.get("task_instance")',
            '    task_id = getattr(task_instance, "task_id", "unknown")',
            '    channels = ", ".join(ALERT_CHANNELS) or "no alert channels configured"',
            '    print(f"[de-agent] {PROJECT_NAME}: task {task_id} failed; alerting {channels}")',
            "",
            "",
            "default_args = {",
            *default_args,
            "}",
            "",
            "with DAG(",
            f"    dag_id={dag_id!r},",
            f"    description={('dbt build for ' + project_name + ' (' + warehouse + ')')!r},",
            f"    schedule={schedule.cron!r},",
            f"    start_date=pendulum.datetime(2024, 1, 1, tz={schedule.timezone!r}),",
            f"    catchup={schedule.catchup},",
            f"    max_active_runs={schedule.max_active_runs},",
            f"    dagrun_timeout=timedelta(minutes={schedule.timeout_minutes}),",
            f"    is_paused_upon_creation={not schedule.enabled},",
            "    default_args=default_args,",
            f"    tags={tags!r},",
            ") as dag:",
            *tasks,
            "",
            "    " + " >> ".join(chain),
            "",
        ]
        return "\n".join(lines)

    @staticmethod
    def _bash_task(task_id: str, command_expr: str) -> str:
        return (
            f"    {task_id} = BashOperator(\n"
            f"        task_id={task_id!r},\n"
            f"        bash_command={command_expr},\n"
            "        env=DBT_ENV,\n"
            "        append_env=True,\n"
            "    )"
        )

    # ------------------------------------------------------------------ GitHub Actions

    def render_github_workflow(
        self,
        schedule: ScheduleSpec,
        validation: ScheduleValidation,
        project_name: str,
        warehouse: str,
        layer_folders: list[str],
    ) -> str:
        adapter = WAREHOUSE_ADAPTERS.get(warehouse, f"dbt-{warehouse}")
        utc_cron = validation.utc_cron or schedule.cron
        full_refresh_expr = (
            "--full-refresh"
            if schedule.full_refresh
            else _gh("github.event_name == 'workflow_dispatch' && inputs.full_refresh && '--full-refresh' || ''")
        )
        selects = [s for _, s in self._build_steps(schedule, layer_folders)]
        attempts = schedule.retries + 1
        delay_s = schedule.retry_delay_minutes * 60

        lines = [
            "# GitHub Actions workflow generated by de-agent Schedule-as-Code. Regenerate from planner.json.",
            f'name: "dbt {project_name} / {schedule.name}"',
            "",
            '"on":',
        ]
        if schedule.enabled:
            lines += [
                "  schedule:",
                f"    # {schedule.cron} in {schedule.timezone} ({validation.utc_note}) -> {utc_cron} UTC",
                f"    # {validation.human_summary}",
                f'    - cron: "{utc_cron}"',
            ]
        else:
            lines.append("  # schedule disabled in planner.json: manual runs only")
        lines += [
            "  workflow_dispatch:",
            "    inputs:",
            "      full_refresh:",
            '        description: "Rebuild incremental models from scratch"',
            "        type: boolean",
            f"        default: {str(schedule.full_refresh).lower()}",
            "",
            "concurrency:",
            f'  group: "dbt-{project_name}-{schedule.name}"',
            "  cancel-in-progress: false",
            "",
            "permissions:",
            "  contents: read",
            "",
            "jobs:",
            "  dbt:",
            f'    name: "dbt build ({warehouse})"',
            "    runs-on: ubuntu-latest",
            f"    timeout-minutes: {schedule.timeout_minutes}",
            "    env:",
            "      DBT_TARGET: prod",
            "      DBT_PROFILES_DIR: " + _gh("github.workspace"),
            f'      FULL_REFRESH_FLAG: "{full_refresh_expr}"',
        ]
        lines += self._warehouse_env(warehouse)
        lines += [
            "    steps:",
            "      - uses: actions/checkout@v4",
            "      - uses: actions/setup-python@v5",
            "        with:",
            '          python-version: "3.12"',
            '      - name: "Install dbt"',
            f'        run: pip install "dbt-core>=1.8,<2" "{adapter}>=1.8,<2"',
        ]
        if warehouse == "bigquery":
            lines += [
                '      - name: "Write GCP service-account key"',
                "        env:",
                "          GCP_SA_KEY: " + _gh("secrets.GCP_SA_KEY"),
                "        run: |",
                '          printf \'%s\' "$GCP_SA_KEY" > "$RUNNER_TEMP/gcp-sa.json"',
                '          echo "DBT_BIGQUERY_KEYFILE=$RUNNER_TEMP/gcp-sa.json" >> "$GITHUB_ENV"',
            ]
        if schedule.run_source_freshness:
            lines += [
                '      - name: "dbt source freshness"',
                '        run: dbt source freshness --target "$DBT_TARGET"',
            ]
        build_cmds = [f'dbt build {s} --target "$DBT_TARGET" $FULL_REFRESH_FLAG'.replace("  ", " ") for s in selects]
        lines += [
            f'      - name: "dbt build (retries: {schedule.retries})"',
            "        run: |",
            "          run_build() {",
            *[f"            {cmd} || return 1" for cmd in build_cmds],
            "          }",
            f"          for attempt in $(seq 1 {attempts}); do",
            "            if run_build; then exit 0; fi",
            f'            echo "dbt build attempt $attempt failed"; [ "$attempt" -lt {attempts} ] && sleep {delay_s}',
            "          done",
            "          exit 1",
            '      - name: "dbt docs generate"',
            '        run: dbt docs generate --target "$DBT_TARGET"',
        ]
        if schedule.alert_channels:
            lines += [
                '      - name: "Alert on failure"',
                "        if: failure()",
                f'        run: echo "::error::dbt run failed; notify {", ".join(schedule.alert_channels)}"',
            ]
        return "\n".join(lines) + "\n"

    @staticmethod
    def _warehouse_env(warehouse: str) -> list[str]:
        if warehouse == "bigquery":
            return [
                "      DBT_BIGQUERY_PROJECT: " + _gh("vars.GCP_PROJECT_ID"),
                "      DBT_BIGQUERY_DATASET: " + _gh("vars.DBT_BIGQUERY_DATASET || 'analytics'"),
            ]
        if warehouse == "snowflake":
            return [
                "      DBT_SNOWFLAKE_ACCOUNT: " + _gh("secrets.SNOWFLAKE_ACCOUNT"),
                "      DBT_SNOWFLAKE_USER: " + _gh("secrets.SNOWFLAKE_USER"),
                "      DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY: " + _gh("secrets.SNOWFLAKE_PRIVATE_KEY"),
                "      DBT_SNOWFLAKE_ROLE: " + _gh("vars.SNOWFLAKE_ROLE"),
                "      DBT_SNOWFLAKE_DATABASE: " + _gh("vars.SNOWFLAKE_DATABASE"),
                "      DBT_SNOWFLAKE_WAREHOUSE: " + _gh("vars.SNOWFLAKE_WAREHOUSE"),
            ]
        return ['      DBT_DUCKDB_PATH: "warehouse.duckdb"']


__all__ = [
    "MIN_INTERVAL_MINUTES",
    "CronError",
    "CronExpression",
    "ScheduleGenerator",
    "ScheduleValidation",
    "describe_cron",
    "next_runs",
    "parse_cron",
    "resolve_timezone",
    "to_utc_cron",
]
