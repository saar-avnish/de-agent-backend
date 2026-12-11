from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, Field


def current_utc_iso() -> str:
    return datetime.now(UTC).isoformat()


PromotionStatus = Literal["NOT_REQUESTED", "PENDING_APPROVAL", "APPROVED", "PROMOTED", "REJECTED"]

# Per-stage lifecycle shown in ``ExecutionReport.stage_states`` (keys "1".."4").
StageState = Literal["NOT_STARTED", "RUNNING", "AWAITING_APPROVAL", "PASSED", "APPROVED", "REJECTED", "FAILED"]
PipelineStatus = Literal["RUNNING", "AWAITING_APPROVAL", "COMPLETED", "FAILED", "REJECTED", "PROMOTED"]

STAGE_NUMBERS = (1, 2, 3, 4)


class StageTrace(BaseModel):
    stage_name: str
    status: str = Field(description="PASSED, FAILED, AWAITING_APPROVAL, REJECTED or SKIPPED")
    success: bool
    started_at: str = Field(default_factory=current_utc_iso)
    completed_at: str | None = None
    duration_ms: float = 0.0
    details: dict[str, Any] = Field(default_factory=dict)
    errors: list[str] = Field(default_factory=list)


class StageApprovalRecord(BaseModel):
    """One human sign-off (or rejection) of a pipeline stage."""

    stage: int = Field(ge=1, le=4)
    stage_name: str
    decision: Literal["APPROVED", "REJECTED"]
    actor_id: str
    actor_role: str
    upstream_chain: list[str] = Field(default_factory=list)
    note: str | None = None
    timestamp: str = Field(default_factory=current_utc_iso)


def _initial_stage_states() -> dict[str, StageState]:
    return dict.fromkeys((str(n) for n in STAGE_NUMBERS), "NOT_STARTED")


class ExecutionReport(BaseModel):
    execution_id: str
    project_name: str
    domain: str | None = None
    warehouse: str | None = None
    success: bool
    short_circuited: bool = False
    stages: list[StageTrace] = Field(default_factory=list)
    gate_3: StageTrace | None = None
    gate_4: StageTrace | None = None
    actor: dict[str, Any] | None = None
    promotion_status: PromotionStatus = "NOT_REQUESTED"
    artifacts: dict[str, Any] = Field(default_factory=dict)
    timestamp: str = Field(default_factory=current_utc_iso)

    # Human-in-the-loop (HITL) state. With hitl_mode the pipeline pauses after every passing stage
    # until an authorized role approves it; without it, Stages 1-3 run straight through.
    hitl_mode: bool = False
    current_stage: int = 1
    awaiting_stage_approval: int | None = None
    stage_approvals: list[StageApprovalRecord] = Field(default_factory=list)
    stage_states: dict[str, StageState] = Field(default_factory=_initial_stage_states)
    pipeline_status: PipelineStatus = "RUNNING"
    schedule_previews: list[dict[str, Any]] = Field(default_factory=list)


PipelineExecutionResponse = ExecutionReport
