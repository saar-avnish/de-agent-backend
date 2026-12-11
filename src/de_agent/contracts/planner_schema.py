from __future__ import annotations

import re
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

IDENTIFIER_REGEX = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
SELECTOR_REGEX = re.compile(r"^[A-Za-z0-9_.:+*@/, -]+$")
TIMEZONE_REGEX = re.compile(r"^[A-Za-z][A-Za-z0-9_+\-]*(/[A-Za-z0-9_+\-]+)*$")
CHANNEL_REGEX = re.compile(r"^[A-Za-z0-9_.@:#/+-]{1,120}$")


class ModelLayer(str, Enum):
    # Canonical Medallion layers
    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"
    PLATINUM = "platinum"
    # Legacy medallion aliases preserved for backward compatibility
    STAGING = "staging"
    INTERMEDIATE = "intermediate"
    MART = "mart"


class KimballType(str, Enum):
    SOURCE_MIRROR = "source_mirror"
    STAGING = "staging"
    INTERMEDIATE = "intermediate"
    DIMENSION = "dimension"
    FACT = "fact"
    BRIDGE = "bridge"
    AGGREGATE = "aggregate"
    OBT = "obt"


class ColumnRole(str, Enum):
    PRIMARY_KEY = "primary_key"
    FOREIGN_KEY = "foreign_key"
    NATURAL_KEY = "natural_key"
    MEASURE = "measure"
    ATTRIBUTE = "attribute"
    AUDIT_TIMESTAMP = "audit_timestamp"


class ScdType(str, Enum):
    TYPE_0 = "type_0"
    TYPE_1 = "type_1"
    TYPE_2 = "type_2"


LAYER_PREFIX_RULES: dict[str, tuple[str, ...]] = {
    "bronze": ("brz_",),
    "silver": ("stg_", "int_"),
    "gold": ("dim_", "fct_", "brg_"),
    "platinum": ("agg_", "obt_"),
    "staging": ("stg_",),
    "intermediate": ("int_",),
    "mart": ("dim_", "fct_"),
}


class ColumnSpec(BaseModel):
    name: str = Field(..., min_length=1, description="Column name")
    data_type: str = Field(default="varchar", description="Data warehouse data type")
    description: str | None = Field(default=None, description="Column documentation")
    column_role: ColumnRole | None = Field(
        default=None,
        description="Kimball semantic role: primary_key, foreign_key, natural_key, measure, attribute, audit_timestamp",
    )
    is_pii: bool = Field(default=False, description="Whether this column holds personally identifiable information")
    pii_type: str | None = Field(
        default=None, description="PII category e.g. SSN, EMAIL, PHONE, FINANCIAL, PASSPORT, IP"
    )
    data_tests: list[str] = Field(default_factory=list, description="dbt column data tests (e.g. unique, not_null)")
    quote: bool | None = Field(default=None, description="Whether column name requires quotes")

    @field_validator("name")
    @classmethod
    def validate_column_identifier(cls, v: str) -> str:
        v = v.strip()
        if not IDENTIFIER_REGEX.match(v):
            raise ValueError(f"Column name '{v}' is not a valid SQL identifier (must match ^[a-zA-Z_][a-zA-Z0-9_]*$).")
        return v

    @model_validator(mode="after")
    def validate_pii_governance(self) -> ColumnSpec:
        if self.is_pii and (not self.pii_type or not self.pii_type.strip()):
            raise ValueError(
                f"PII Governance violation: Column '{self.name}' is flagged as is_pii=True but lacks mandatory pii_type classification (e.g., SSN, EMAIL, PHONE, FINANCIAL, PASSPORT, IP)."
            )
        return self


class TddFixtureGivenSpec(BaseModel):
    input: str = Field(..., description="Target upstream ref() or source() identifier")
    rows: list[dict[str, Any]] = Field(default_factory=list, description="Mock input row tuples")


class TddFixtureExpectSpec(BaseModel):
    rows: list[dict[str, Any]] = Field(default_factory=list, description="Expected calculated output row tuples")


class TddFixtureSpec(BaseModel):
    test_name: str = Field(..., min_length=1, description="Native dbt 1.8+ unit test name")
    description: str | None = Field(default=None, description="Intent of unit test")
    given: list[TddFixtureGivenSpec] = Field(default_factory=list, description="Given inputs")
    expect: TddFixtureExpectSpec = Field(..., description="Expected output")


class ModelSpec(BaseModel):
    name: str = Field(..., min_length=1, description="Model identifier with mandatory medallion prefix")
    layer: ModelLayer = Field(
        ...,
        description="Medallion layer: bronze, silver, gold, platinum (or legacy staging, intermediate, mart)",
    )
    sub_layer: str | None = Field(default=None, description="Optional medallion sub-layer classification")
    kimball_type: KimballType | None = Field(
        default=None,
        description="Kimball pattern type: source_mirror, staging, intermediate, dimension, fact, bridge, aggregate, obt",
    )
    domain: str = Field(..., min_length=1, description="Business domain e.g. sales, finance, marketing")
    estimated_row_count: int = Field(
        default=0, ge=0, description="Estimated target row count for materialization routing"
    )
    row_count: int = Field(default=0, ge=0, description="Target row count, must be non-negative")
    is_time_series: bool = Field(default=False, description="Flag indicating time-series append/merge characteristics")
    grain: list[str] = Field(..., min_length=1, description="Kimball grain / natural primary keys")
    scd_type: ScdType | None = Field(default=None, description="Slowly Changing Dimension type for dimensional models")
    dependencies: list[str] = Field(default_factory=list, description="Upstream dependencies (ref/source expressions)")
    columns: list[ColumnSpec] = Field(default_factory=list, description="Column level contracts and tests")
    tdd_fixtures: list[TddFixtureSpec] = Field(default_factory=list, description="Native dbt 1.8+ unit test fixtures")

    @field_validator("name")
    @classmethod
    def validate_model_identifier(cls, v: str) -> str:
        v = v.strip()
        if not IDENTIFIER_REGEX.match(v):
            raise ValueError(f"Model name '{v}' is not a valid SQL identifier (must match ^[a-zA-Z_][a-zA-Z0-9_]*$).")
        return v

    @model_validator(mode="after")
    def validate_medallion_prefix_and_kimball(self) -> ModelSpec:
        # Synchronize row_count and estimated_row_count if only one is specified
        if self.row_count != 0 and self.estimated_row_count == 0:
            self.estimated_row_count = self.row_count
        elif self.estimated_row_count != 0 and self.row_count == 0:
            self.row_count = self.estimated_row_count

        name = self.name.lower()
        layer_str = self.layer.value if isinstance(self.layer, ModelLayer) else str(self.layer).lower()

        # Enforce strict Medallion / Kimball naming conventions
        allowed_prefixes = LAYER_PREFIX_RULES.get(layer_str, ())
        if allowed_prefixes and not name.startswith(allowed_prefixes):
            formatted = " or ".join(f"'{p}'" for p in allowed_prefixes)
            raise ValueError(
                f"Model prefix violation: Model '{self.name}' in layer '{layer_str}' must start with prefix {formatted}."
            )

        # Enforce scd_type whenever kimball_type is dimension
        if self.kimball_type == KimballType.DIMENSION and self.scd_type is None:
            raise ValueError(
                f"Kimball dimension governance violation: Model '{self.name}' with kimball_type='dimension' "
                f"must specify scd_type ('type_0', 'type_1', or 'type_2')."
            )

        # Enforce SCD Type-2 metadata validation if specified
        if self.scd_type == ScdType.TYPE_2:
            existing_col_names = {c.name.lower() for c in self.columns}
            required_scd2_fields = ["valid_from", "valid_to", "is_current"]
            missing = [f for f in required_scd2_fields if f not in existing_col_names]
            for f in missing:
                if f in ["valid_from", "valid_to"]:
                    self.columns.append(ColumnSpec(name=f, data_type="timestamp", description=f"SCD2 {f} timestamp"))
                elif f == "is_current":
                    self.columns.append(
                        ColumnSpec(name=f, data_type="boolean", description="SCD2 current record indicator")
                    )

        return self


class SourceTableSpec(BaseModel):
    name: str = Field(..., min_length=1)
    description: str | None = None
    columns: list[ColumnSpec] = Field(default_factory=list)

    @field_validator("name")
    @classmethod
    def validate_table_name(cls, v: str) -> str:
        v = v.strip()
        if not IDENTIFIER_REGEX.match(v):
            raise ValueError(f"Source table name '{v}' is not a valid SQL identifier.")
        return v


class SourceSpec(BaseModel):
    name: str = Field(..., min_length=1)
    schema_name: str | None = None
    database: str | None = None
    description: str | None = None
    tables: list[SourceTableSpec] = Field(default_factory=list)

    @field_validator("name")
    @classmethod
    def validate_source_name(cls, v: str) -> str:
        v = v.strip()
        if not IDENTIFIER_REGEX.match(v):
            raise ValueError(f"Source name '{v}' is not a valid SQL identifier.")
        return v


class ScheduleSpec(BaseModel):
    """Declarative production schedule (Schedule-as-Code) rendered to Airflow and/or GitHub Actions.

    Field ranges are enforced here; cron syntax, timezone and the sub-5-minute cost guardrail are
    validated by Stage 1 (``ScheduleGenerator``) so failures surface as a gate result, not a 422.
    """

    name: str = Field(..., min_length=1, description="Schedule identifier, unique within the planner")
    orchestrator: Literal["airflow", "github_actions", "both"] = "airflow"
    cron: str = Field(..., min_length=1, description="Standard 5-field cron expression, evaluated in `timezone`")
    timezone: str = Field(default="UTC", description="IANA timezone, e.g. Asia/Kolkata")
    dbt_selector: str = Field(default="", description="dbt --select expression; empty builds every layer in order")
    run_source_freshness: bool = True
    full_refresh: bool = False
    retries: int = Field(default=2, ge=0, le=5)
    retry_delay_minutes: int = Field(default=5, ge=1, le=60)
    timeout_minutes: int = Field(default=60, ge=5, le=720)
    sla_minutes: int | None = Field(default=None, ge=1, le=1440)
    max_active_runs: int = Field(default=1, ge=1, le=3)
    catchup: bool = False
    enabled: bool = True
    alert_channels: list[str] = Field(default_factory=list, description="e.g. slack:#data-alerts, email:oncall@x")

    @field_validator("name")
    @classmethod
    def validate_name(cls, v: str) -> str:
        v = v.strip()
        if not IDENTIFIER_REGEX.match(v):
            raise ValueError(f"Schedule name '{v}' is not a valid identifier.")
        return v

    @field_validator("cron", "timezone", "dbt_selector")
    @classmethod
    def strip_text(cls, v: str) -> str:
        return " ".join(v.split())

    # These values are rendered into generated Python and shell commands, so only safe characters pass.
    @field_validator("dbt_selector")
    @classmethod
    def validate_selector(cls, v: str) -> str:
        if v and not SELECTOR_REGEX.match(v):
            raise ValueError(f"dbt_selector '{v}' may only contain letters, digits, spaces and _ . : + * @ / , -")
        return v

    @field_validator("timezone")
    @classmethod
    def validate_timezone_text(cls, v: str) -> str:
        if not TIMEZONE_REGEX.match(v or ""):
            raise ValueError(f"Timezone '{v}' is not an IANA name such as 'UTC' or 'Asia/Kolkata'.")
        return v

    @field_validator("alert_channels")
    @classmethod
    def validate_channels(cls, v: list[str]) -> list[str]:
        cleaned = [c.strip() for c in v if c.strip()]
        bad = [c for c in cleaned if not CHANNEL_REGEX.match(c)]
        if bad:
            raise ValueError(f"Invalid alert channel(s): {', '.join(bad)}")
        return cleaned


class PlannerContract(BaseModel):
    project_name: str = Field(default="de_agent_project", min_length=1)
    warehouse: str = Field(default="duckdb", description="Target warehouse adapter: duckdb, bigquery, snowflake")
    domain: str = Field(..., min_length=1)
    sources: list[SourceSpec] = Field(default_factory=list)
    models: list[ModelSpec] = Field(default_factory=list)
    schedules: list[ScheduleSpec] = Field(default_factory=list, description="Schedule-as-Code definitions")

    @field_validator("schedules")
    @classmethod
    def unique_schedule_names(cls, v: list[ScheduleSpec]) -> list[ScheduleSpec]:
        names = [s.name for s in v]
        dupes = sorted({n for n in names if names.count(n) > 1})
        if dupes:
            raise ValueError(f"Duplicate schedule names: {', '.join(dupes)}")
        return v

    @field_validator("project_name")
    @classmethod
    def validate_project_name(cls, v: str) -> str:
        v = v.strip()
        if not IDENTIFIER_REGEX.match(v):
            raise ValueError(f"Project name '{v}' is not a valid identifier.")
        return v
