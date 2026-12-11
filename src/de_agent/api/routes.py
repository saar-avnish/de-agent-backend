from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import yaml
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field, ValidationError, field_validator

from de_agent.agent.synthesizer.schedule_generator import ScheduleGenerator
from de_agent.contracts.planner_schema import PlannerContract
from de_agent.contracts.result_schema import ExecutionReport, PipelineExecutionResponse
from de_agent.dbt_runtime.dbt_adapter import OFFLINE_VERIFY_COMMAND, SUPPORTED_WAREHOUSES, DbtAdapter
from de_agent.pipeline.gate_chain import SCHEDULE_ARTIFACT_PREFIXES, GateChainPipeline
from de_agent.pipeline.hitl import StageDecisionError, stage_decision_service
from de_agent.pipeline.orchestrator import PipelineOrchestrator
from de_agent.pipeline.stage4_gate import Stage4Error, production_approval_gate
from de_agent.pipeline.stage_state import find_stage_trace, sync_stage_states
from de_agent.security.rbac import ActorContext, get_current_actor, require_permission
from de_agent.storage.artifact_store import artifact_store
from de_agent.storage.execution_store import RuntimeConfig, execution_store

# Every route resolves the caller from trusted upstream proxy headers (authorization only, never 401).
router = APIRouter(dependencies=[Depends(get_current_actor)])

# Optional override workspace directory for isolated tests (tmp_path)
_override_workspace_dir: Path | None = None


def get_workspace_dir() -> Path | None:
    return _override_workspace_dir


def set_workspace_dir(path: Path | str) -> None:
    global _override_workspace_dir
    _override_workspace_dir = Path(path).resolve()


def reset_workspace_dir() -> None:
    global _override_workspace_dir
    _override_workspace_dir = None


class DbtInitRequest(BaseModel):
    project_name: str = Field(default="enterprise_dw")
    warehouse: str = Field(default="duckdb")


class DbtInitResponse(BaseModel):
    project_name: str
    warehouse: str
    workspace_dir: str
    status: str
    message: str


class RunPipelineRequest(BaseModel):
    planner: dict[str, Any]
    manifest_models: dict[str, Any] | None = None
    hitl_mode: bool = False


# Git ref names: letters, digits, ".", "_", "/", "-"; no leading "-" and no "..".
BRANCH_REGEX = r"^[A-Za-z0-9._/][A-Za-z0-9._/-]{0,199}$"


class StageDecisionRequest(BaseModel):
    decision: Literal["approve", "reject"]
    note: str | None = Field(default=None, max_length=2000)
    target_branch: str | None = Field(default=None, pattern=BRANCH_REGEX)

    @field_validator("target_branch")
    @classmethod
    def _no_parent_refs(cls, value: str | None) -> str | None:
        if value is not None and ".." in value:
            raise ValueError("target_branch must not contain '..'")
        return value


class SchedulePreviewRequest(BaseModel):
    schedule: dict[str, Any]
    planner: dict[str, Any] | None = None


class SchedulesUpdateRequest(BaseModel):
    schedules: list[dict[str, Any]]


class ProfilesUpdateRequest(BaseModel):
    content: str = Field(description="Full profiles.yml document")


class PromotionRequest(BaseModel):
    note: str | None = None


class ApproveProductionRequest(BaseModel):
    target_warehouse: Literal["duckdb", "bigquery", "snowflake"] | None = None
    export_format: Literal["pr", "zip"] = "pr"
    base_branch: str = Field(default="main", min_length=1)
    comment: str | None = None


class RejectProductionRequest(BaseModel):
    reason: str | None = None


# ---------------------------------------------------------------------- helpers


def _get_report_for(exec_id: str, actor: ActorContext) -> ExecutionReport:
    """Loads an execution and enforces the caller's X-Allowed-Domains scope (404 / 403)."""
    report = execution_store.get(exec_id)
    if not report:
        raise HTTPException(status_code=404, detail=f"Execution '{exec_id}' not found")
    actor.assert_domain_access(report.domain)
    return report


def _latest_accessible(actor: ActorContext) -> ExecutionReport | None:
    return next((r for r in execution_store.list_all() if actor.can_access_domain(r.domain)), None)


def _stage4_http(ex: Stage4Error | StageDecisionError) -> HTTPException:
    return HTTPException(status_code=ex.status_code, detail=ex.message)


# ---------------------------------------------------------------------- caller context


@router.get("/context/actor")
def get_context_actor(actor: ActorContext = Depends(get_current_actor)) -> dict[str, Any]:
    """Returns the upstream-asserted actor and its effective permission flags (no authentication)."""
    return {
        "actor": actor.model_dump(mode="json"),
        "permissions": actor.permissions(),
    }


# ---------------------------------------------------------------------- runtime


@router.post("/dbt/init", response_model=DbtInitResponse)
def init_dbt_workspace(
    req: DbtInitRequest,
    actor: ActorContext = Depends(require_permission("can_init_runtime")),
) -> DbtInitResponse:
    """Verifies dbt runtime and bootstraps in-memory configuration without writing persistent disk files.

    Cloud warehouses without a local adapter plugin or credentials are verified in offline dialect
    mode (200) rather than failing; DuckDB always runs a live `dbt debug` in an ephemeral sandbox.
    """
    warehouse = (req.warehouse or "duckdb").strip().lower()
    if warehouse not in SUPPORTED_WAREHOUSES:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported warehouse '{req.warehouse}'. Supported: {', '.join(SUPPORTED_WAREHOUSES)}.",
        )
    try:
        verify_res = DbtAdapter.verify_runtime(warehouse=warehouse, project_name=req.project_name)
    except Exception as ex:
        raise HTTPException(
            status_code=500, detail=f"dbt runtime verification failed for '{req.warehouse}': {ex!s}"
        ) from ex

    if not verify_res.success:
        raise HTTPException(
            status_code=500,
            detail=f"dbt runtime debug check failed for '{req.warehouse}': {verify_res.error_summary or verify_res.stderr or verify_res.stdout}",
        )

    if verify_res.command == OFFLINE_VERIFY_COMMAND:
        msg = verify_res.stdout.splitlines()[0]
    elif warehouse == "duckdb":
        msg = f"Runtime verified for '{warehouse}' in ephemeral in-memory sandbox (zero host disk footprint)."
    else:
        msg = f"Live dbt debug succeeded for '{warehouse}' using environment-provided credentials."
    config = RuntimeConfig(
        project_name=req.project_name,
        warehouse=warehouse,
        dialect_path=":memory:" if warehouse == "duckdb" else warehouse,
        status="INITIALIZED",
        message=msg,
    )
    execution_store.set_runtime_config(config)

    return DbtInitResponse(
        project_name=req.project_name,
        warehouse=warehouse,
        workspace_dir=":memory:" if not _override_workspace_dir else str(_override_workspace_dir),
        status="INITIALIZED",
        message=msg,
    )


@router.get("/dbt/runtime", response_model=RuntimeConfig)
def get_runtime_configuration() -> RuntimeConfig:
    """Fetches the active dbt runtime configuration and health state."""
    return execution_store.get_runtime_config()


# ---------------------------------------------------------------------- Stage 1-3 runs


@router.post("/stages/run-to-stage-2", response_model=ExecutionReport)
def run_stages_up_to_stage_2(
    req: RunPipelineRequest,
    actor: ActorContext = Depends(require_permission("can_run_pipeline")),
) -> ExecutionReport:
    """Executes 2-Stage Gate Chain: Stage 1 (Contract & PII) -> Stage 2 (Graph & dbt Synthesis). Stores report in server state."""
    pipeline = GateChainPipeline(workspace_dir=_override_workspace_dir)
    report = pipeline.run(
        raw_planner=req.planner,
        manifest_models=req.manifest_models,
        max_stage=2,
        actor=actor,
    )
    return actor.redact_report(report)


@router.post("/stages/run-to-stage-3", response_model=PipelineExecutionResponse)
def run_stages_up_to_stage_3(
    req: RunPipelineRequest,
    actor: ActorContext = Depends(require_permission("can_run_pipeline")),
) -> PipelineExecutionResponse:
    """Executes 3-Stage Gate Chain: Stage 1 -> Stage 2 -> Stage 3 (warehouse-native SQL, SQL linter & dbt unit tests)."""
    orchestrator = PipelineOrchestrator(workspace_dir=_override_workspace_dir)
    report = orchestrator.run_to_stage_3(
        raw_planner=req.planner,
        manifest_models=req.manifest_models,
        actor=actor,
    )
    return actor.redact_report(report)


@router.post("/stages/run", response_model=PipelineExecutionResponse)
def run_full_pipeline(
    req: RunPipelineRequest,
    hitl_mode: bool | None = Query(default=None, description="Pause after every stage for human approval."),
    actor: ActorContext = Depends(require_permission("can_run_pipeline")),
) -> PipelineExecutionResponse:
    """Executes the Stage 1 -> 3 pipeline. Stage 4 is a separate approval workflow.

    ``hitl_mode`` (query parameter or body field, default false) runs Stage 1 only and parks it as
    AWAITING_APPROVAL; each approval via ``.../stages/{stage}/decision`` runs the next stage.
    """
    orchestrator = PipelineOrchestrator(workspace_dir=_override_workspace_dir)
    report = orchestrator.run(
        raw_planner=req.planner,
        manifest_models=req.manifest_models,
        actor=actor,
        hitl_mode=req.hitl_mode if hitl_mode is None else hitl_mode,
    )
    return actor.redact_report(report)


@router.post("/stages/executions/{exec_id}/stages/{stage}/decision", response_model=ExecutionReport)
def decide_stage(
    exec_id: str,
    stage: int,
    req: StageDecisionRequest,
    actor: ActorContext = Depends(get_current_actor),
) -> ExecutionReport:
    """HITL sign-off for the stage awaiting approval (409 for any other stage).

    Approve runs the next stage (1 -> 2 -> 3), parks Stage 4 for an admin (3), or exports the GitOps
    release (4). Reject ends the run. Roles: Stages 1-2 contributor/maintainer/admin, Stage 3
    maintainer/admin, Stage 4 admin.
    """
    _get_report_for(exec_id, actor)
    try:
        report = stage_decision_service.decide(
            exec_id,
            stage,
            req.decision,
            actor,
            note=req.note,
            target_branch=req.target_branch,
            workspace_dir=_override_workspace_dir,
        )
    except StageDecisionError as ex:
        raise _stage4_http(ex) from ex
    return actor.redact_report(report)


# ---------------------------------------------------------------------- Schedule-as-Code


@router.post("/schedules/preview")
def preview_schedule(req: SchedulePreviewRequest) -> dict[str, Any]:
    """Validates a draft schedule (cron, timezone, 5-minute cost guardrail) and renders its files.

    Invalid input is reported as ``valid: false`` with a reason (200), never as an HTTP error.
    """
    return ScheduleGenerator().preview(req.schedule, req.planner)


@router.put("/stages/executions/{exec_id}/schedules")
def update_execution_schedules(
    exec_id: str,
    req: SchedulesUpdateRequest,
    actor: ActorContext = Depends(require_permission("can_edit_schedules")),
) -> dict[str, Any]:
    """Replaces an execution's schedules and regenerates its Airflow DAG / GitHub Actions files."""
    report = _get_report_for(exec_id, actor)
    if report.promotion_status not in {"NOT_REQUESTED", "REJECTED"}:
        raise HTTPException(
            status_code=409,
            detail=f"Schedules are locked while execution '{exec_id}' is '{report.promotion_status}'.",
        )
    state = execution_store.get_state(exec_id)
    if state is None:
        raise HTTPException(
            status_code=409, detail=f"Execution '{exec_id}' has no validated planner (Stage 1 did not pass)."
        )

    try:
        planner = PlannerContract.model_validate({**state.planner, "schedules": req.schedules})
    except ValidationError as ex:
        raise HTTPException(status_code=422, detail=f"Invalid schedules: {ex.errors(include_url=False)}") from ex
    generator = ScheduleGenerator()
    checks = generator.validate_all(planner)
    invalid = [c for c in checks if not c.valid]
    if invalid:
        raise HTTPException(
            status_code=422, detail="Invalid schedule(s): " + "; ".join(f"'{c.name}': {c.error}" for c in invalid)
        )

    files = generator.generate(planner)
    stage_2_ran = "dbt_project.yml" in state.workspace_files
    state.planner = planner.model_dump(mode="json")
    if stage_2_ran:
        state.workspace_files = {
            path: content
            for path, content in state.workspace_files.items()
            if not path.startswith(SCHEDULE_ARTIFACT_PREFIXES)
        } | files
        artifact_store.replace_generated(exec_id, SCHEDULE_ARTIFACT_PREFIXES, files)
        stage_2 = find_stage_trace(report, 2)
        if stage_2 is not None:
            stage_2.details["schedule_files"] = sorted(files)
    execution_store.save_state(exec_id, state)

    report.schedule_previews = [c.model_dump() for c in checks]
    stage_1 = find_stage_trace(report, 1)
    if stage_1 is not None:
        stage_1.details["schedules"] = report.schedule_previews
        stage_1.details["schedules_count"] = len(checks)
    sync_stage_states(report)
    execution_store.update(report)
    production_approval_gate.audit_log.record(
        exec_id,
        "SCHEDULES_UPDATED",
        actor.audit_trace(),
        report.promotion_status,
        {"schedules": [c.name for c in checks], "files": sorted(files)},
    )
    return {
        "execution_id": exec_id,
        "status": "UPDATED",
        "schedules": report.schedule_previews,
        "generated_files": files if stage_2_ran else {},
        "pending_files": {} if stage_2_ran else files,
        "report": actor.redact_report(report).model_dump(),
        "updated_by": actor.audit_trace(),
    }


# ---------------------------------------------------------------------- reads (domain-scoped, redacted)


@router.get("/stages/executions/latest", response_model=ExecutionReport)
def get_latest_execution(actor: ActorContext = Depends(get_current_actor)) -> ExecutionReport:
    """Most recent execution within the caller's allowed domains."""
    report = _latest_accessible(actor)
    if not report:
        raise HTTPException(status_code=404, detail="No pipeline executions recorded yet")
    actor.assert_domain_access(report.domain)
    return actor.redact_report(report)


@router.get("/stages/executions/{exec_id}", response_model=ExecutionReport)
def get_execution_by_id(exec_id: str, actor: ActorContext = Depends(get_current_actor)) -> ExecutionReport:
    """Fetches a specific execution report by ID from backend state store."""
    return actor.redact_report(_get_report_for(exec_id, actor))


@router.get("/stages/executions/{exec_id}/artifacts")
def get_execution_artifacts(exec_id: str, actor: ActorContext = Depends(get_current_actor)) -> dict[str, Any]:
    """Retrieves all synthesized artifacts captured for a specific execution ID."""
    report = execution_store.get(exec_id)
    if report is not None:
        actor.assert_domain_access(report.domain)
    artifacts = artifact_store.get_artifacts(exec_id)
    return {
        "execution_id": exec_id,
        "count": len(artifacts),
        "artifacts": actor.redact_artifacts(artifacts, report=report),
    }


@router.get("/stages/workspace-files")
def list_workspace_files(actor: ActorContext = Depends(get_current_actor)) -> dict[str, Any]:
    """Returns non-binary, human-readable files (YAML, SQL, manifest.json, dbt.log) in the active or test workspace."""
    if _override_workspace_dir and _override_workspace_dir.exists():
        # Captures from the test override directory, filtering noise
        artifacts = artifact_store.capture_artifacts("override_test", _override_workspace_dir)
        return {
            "workspace_dir": str(_override_workspace_dir),
            "files": actor.redact_artifacts(artifacts),
        }

    # Default: artifacts of the latest execution the caller may access, held in server memory
    latest = _latest_accessible(actor)
    if latest is None:
        return {"workspace_dir": ":memory:", "files": []}
    actor.assert_domain_access(latest.domain)
    return {
        "workspace_dir": ":memory:",
        "files": actor.redact_artifacts(artifact_store.get_artifacts(latest.execution_id), report=latest),
    }


# ---------------------------------------------------------------------- profiles.yml & Stage 4


@router.put("/stages/executions/{exec_id}/profiles")
def update_execution_profiles(
    exec_id: str,
    req: ProfilesUpdateRequest,
    actor: ActorContext = Depends(require_permission("can_edit_profiles")),
) -> dict[str, Any]:
    """Validates and stores an edited profiles.yml override used by the Stage 4 GitOps release."""
    report = _get_report_for(exec_id, actor)
    if report.promotion_status not in {"NOT_REQUESTED", "REJECTED"}:
        raise HTTPException(
            status_code=409,
            detail=f"profiles.yml is locked while execution '{exec_id}' is '{report.promotion_status}'.",
        )

    try:
        parsed = yaml.safe_load(req.content)
    except yaml.YAMLError as ex:
        raise HTTPException(status_code=422, detail=f"Invalid YAML syntax in profiles.yml: {ex}") from ex
    if not isinstance(parsed, dict) or not parsed:
        raise HTTPException(status_code=422, detail="profiles.yml must be a mapping of profile names to profiles.")
    profiles = {k: v for k, v in parsed.items() if k != "config"}
    for name, profile in profiles.items():
        if not isinstance(profile, dict) or not isinstance(profile.get("outputs"), dict) or not profile["outputs"]:
            raise HTTPException(status_code=422, detail=f"Profile '{name}' must define a non-empty 'outputs' mapping.")
        target = profile.get("target")
        if target is not None and target not in profile["outputs"] and "{{" not in str(target):
            raise HTTPException(
                status_code=422, detail=f"Profile '{name}' target '{target}' is not defined in outputs."
            )
        for out_name, output in profile["outputs"].items():
            if not isinstance(output, dict) or not output.get("type"):
                raise HTTPException(status_code=422, detail=f"Output '{name}.{out_name}' must declare a 'type'.")

    artifact = artifact_store.save_custom_artifact(exec_id, "profiles.yml", req.content, "yaml")
    production_approval_gate.audit_log.record(
        exec_id,
        "PROFILES_UPDATED",
        actor.audit_trace(),
        report.promotion_status,
        {"size_bytes": artifact.size_bytes, "profiles": sorted(profiles)},
    )
    return {
        "execution_id": exec_id,
        "status": "UPDATED",
        "artifact": artifact.model_dump(),
        "updated_by": actor.audit_trace(),
    }


@router.post("/stages/executions/{exec_id}/request-promotion")
def request_production_promotion(
    exec_id: str,
    req: PromotionRequest | None = None,
    actor: ActorContext = Depends(require_permission("can_request_promotion")),
) -> dict[str, Any]:
    """Moves a Stage 1-3 verified execution to PENDING_APPROVAL for an admin decision."""
    _get_report_for(exec_id, actor)
    try:
        report = production_approval_gate.request_promotion(exec_id, actor, note=req.note if req else None)
    except Stage4Error as ex:
        raise _stage4_http(ex) from ex
    return {
        "execution_id": exec_id,
        "promotion_status": report.promotion_status,
        "requested_by": actor.audit_trace(),
    }


@router.post("/stages/executions/{exec_id}/approve-production")
def approve_production_release(
    exec_id: str,
    req: ApproveProductionRequest | None = None,
    actor: ActorContext = Depends(require_permission("can_approve_production")),
) -> dict[str, Any]:
    """Stage 4 (admin only): approves the release and exports the GitOps PR payload / bundle."""
    _get_report_for(exec_id, actor)
    req = req or ApproveProductionRequest()
    try:
        return production_approval_gate.approve_and_export(
            exec_id,
            actor,
            target_warehouse=req.target_warehouse,
            export_format=req.export_format,
            base_branch=req.base_branch,
            comment=req.comment,
        )
    except Stage4Error as ex:
        raise _stage4_http(ex) from ex


@router.post("/stages/executions/{exec_id}/reject-production")
def reject_production_release(
    exec_id: str,
    req: RejectProductionRequest | None = None,
    actor: ActorContext = Depends(require_permission("can_approve_production")),
) -> dict[str, Any]:
    """Stage 4 (admin only): rejects a pending promotion request."""
    _get_report_for(exec_id, actor)
    try:
        report = production_approval_gate.reject(exec_id, actor, reason=req.reason if req else None)
    except Stage4Error as ex:
        raise _stage4_http(ex) from ex
    return {"execution_id": exec_id, "promotion_status": report.promotion_status, "rejected_by": actor.audit_trace()}


@router.get("/stages/executions/{exec_id}/audit")
def get_execution_audit_trail(exec_id: str, actor: ActorContext = Depends(get_current_actor)) -> dict[str, Any]:
    """Returns the Stage 4 audit trail (promotion requests, approvals, profile edits) for an execution."""
    _get_report_for(exec_id, actor)
    try:
        records = production_approval_gate.audit_trail(exec_id)
    except Stage4Error as ex:
        raise _stage4_http(ex) from ex
    return {"execution_id": exec_id, "count": len(records), "records": records}
