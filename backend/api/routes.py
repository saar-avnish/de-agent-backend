from __future__ import annotations
from typing import Dict, Any, Optional, List
from pathlib import Path
from typing import Literal

import yaml
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from backend.contracts.result_schema import ExecutionReport, PipelineExecutionResponse
from backend.pipeline.gate_chain import GateChainPipeline
from backend.pipeline.orchestrator import PipelineOrchestrator
from backend.dbt_runtime.dbt_adapter import DbtAdapter
from backend.storage.execution_store import execution_store, RuntimeConfig
from backend.storage.artifact_store import artifact_store
from backend.pipeline.stage4_gate import Stage4Error, production_approval_gate
from backend.security.rbac import ActorContext, get_current_actor, is_strict_mode, require_permission
from backend.security.pii_masking import mask_artifacts, mask_report, pii_columns_from_report


router = APIRouter()

# Optional override workspace directory for isolated tests (tmp_path)
_override_workspace_dir: Optional[Path] = None


def get_workspace_dir() -> Optional[Path]:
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
    planner: Dict[str, Any]
    manifest_models: Optional[Dict[str, Any]] = None


class ProfilesUpdateRequest(BaseModel):
    content: str = Field(description="Full profiles.yml document")


class PromotionRequest(BaseModel):
    note: Optional[str] = None


class ApproveProductionRequest(BaseModel):
    target_warehouse: Optional[Literal["duckdb", "bigquery", "snowflake"]] = None
    export_format: Literal["pr", "zip"] = "pr"
    base_branch: str = Field(default="main", min_length=1)
    comment: Optional[str] = None


class RejectProductionRequest(BaseModel):
    reason: Optional[str] = None


def _present(report: ExecutionReport, actor: ActorContext) -> ExecutionReport:
    """Masks PII governance details for actors lacking can_view_unmasked_pii (stored report is untouched)."""
    return report if actor.can_view_unmasked_pii else mask_report(report)


def _attach_actor(report: ExecutionReport, actor: ActorContext) -> ExecutionReport:
    report.actor = actor.audit_trace()
    execution_store.update(report)
    return report


def _stage4_http(ex: Stage4Error) -> HTTPException:
    return HTTPException(status_code=ex.status_code, detail=ex.message)


@router.get("/auth/me")
def get_auth_me(actor: ActorContext = Depends(get_current_actor)) -> Dict[str, Any]:
    """Returns the resolved upstream actor and its effective permission flags for the frontend IDE."""
    return {
        "actor": actor.model_dump(mode="json"),
        "permissions": actor.permissions(),
        "rbac_strict": is_strict_mode(),
    }


@router.post("/dbt/init", response_model=DbtInitResponse)
def init_dbt_workspace(
    req: DbtInitRequest,
    actor: ActorContext = Depends(require_permission("can_init_runtime")),
) -> DbtInitResponse:
    """Verifies dbt runtime and bootstraps in-memory configuration without writing persistent disk files."""
    try:
        verify_res = DbtAdapter.verify_runtime(
            warehouse=req.warehouse,
            project_name=req.project_name
        )
    except Exception as ex:
        raise HTTPException(
            status_code=500,
            detail=f"dbt runtime verification failed for '{req.warehouse}': {str(ex)}"
        )

    if not verify_res.success:
        raise HTTPException(
            status_code=500,
            detail=f"dbt runtime debug check failed for '{req.warehouse}': {verify_res.error_summary or verify_res.stderr or verify_res.stdout}"
        )

    msg = f"Runtime verified for '{req.warehouse}' in ephemeral in-memory sandbox (zero host disk footprint)."
    # Update runtime config in server state store
    config = RuntimeConfig(
        project_name=req.project_name,
        warehouse=req.warehouse,
        dialect_path=":memory:" if req.warehouse == "duckdb" else req.warehouse,
        status="INITIALIZED",
        message=msg,
    )
    execution_store.set_runtime_config(config)

    return DbtInitResponse(
        project_name=req.project_name,
        warehouse=req.warehouse,
        workspace_dir=":memory:" if not _override_workspace_dir else str(_override_workspace_dir),
        status="INITIALIZED",
        message=msg,
    )


@router.get("/dbt/runtime", response_model=RuntimeConfig)
def get_runtime_configuration() -> RuntimeConfig:
    """Fetches the active dbt runtime configuration and health state."""
    return execution_store.get_runtime_config()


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
    )
    return _present(_attach_actor(report, actor), actor)


@router.post("/stages/run-to-stage-3", response_model=PipelineExecutionResponse)
def run_stages_up_to_stage_3(
    req: RunPipelineRequest,
    actor: ActorContext = Depends(require_permission("can_run_pipeline")),
) -> PipelineExecutionResponse:
    """Executes 3-Stage Gate Chain: Stage 1 -> Stage 2 -> Stage 3 (CTE SQL, SQLGlot AST Linting & dbt Unit Tests)."""
    orchestrator = PipelineOrchestrator(workspace_dir=_override_workspace_dir)
    report = orchestrator.run_to_stage_3(
        raw_planner=req.planner,
        manifest_models=req.manifest_models,
    )
    return _present(_attach_actor(report, actor), actor)


@router.post("/stages/run", response_model=PipelineExecutionResponse)
def run_full_pipeline(
    req: RunPipelineRequest,
    actor: ActorContext = Depends(require_permission("can_run_pipeline")),
) -> PipelineExecutionResponse:
    """Executes the full Stage 1 -> 3 autonomous pipeline orchestrator. Stage 4 is a separate approval workflow."""
    orchestrator = PipelineOrchestrator(workspace_dir=_override_workspace_dir)
    report = orchestrator.run(
        raw_planner=req.planner,
        manifest_models=req.manifest_models,
    )
    return _present(_attach_actor(report, actor), actor)


@router.get("/stages/executions/latest", response_model=ExecutionReport)
def get_latest_execution(actor: ActorContext = Depends(get_current_actor)) -> ExecutionReport:
    """Fetches the most recent pipeline execution report from backend state store."""
    report = execution_store.get_latest()
    if not report:
        raise HTTPException(status_code=404, detail="No pipeline executions recorded yet")
    return _present(report, actor)


@router.get("/stages/executions/{exec_id}", response_model=ExecutionReport)
def get_execution_by_id(exec_id: str, actor: ActorContext = Depends(get_current_actor)) -> ExecutionReport:
    """Fetches a specific execution report by ID from backend state store."""
    report = execution_store.get(exec_id)
    if not report:
        raise HTTPException(status_code=404, detail=f"Execution '{exec_id}' not found")
    return _present(report, actor)


@router.get("/stages/executions/{exec_id}/artifacts")
def get_execution_artifacts(exec_id: str, actor: ActorContext = Depends(get_current_actor)) -> Dict[str, Any]:
    """Retrieves all synthesized artifacts captured for a specific execution ID."""
    artifacts = artifact_store.get_artifacts(exec_id)
    report = execution_store.get(exec_id)
    if actor.can_view_unmasked_pii or report is None:
        payload = [a.model_dump() for a in artifacts]
    else:
        payload = mask_artifacts(artifacts, pii_columns_from_report(report))
    return {
        "execution_id": exec_id,
        "count": len(artifacts),
        "artifacts": payload,
    }


@router.put("/stages/executions/{exec_id}/profiles")
def update_execution_profiles(
    exec_id: str,
    req: ProfilesUpdateRequest,
    actor: ActorContext = Depends(require_permission("can_edit_profiles")),
) -> Dict[str, Any]:
    """Validates and stores an edited profiles.yml override used by the Stage 4 GitOps release."""
    report = execution_store.get(exec_id)
    if not report:
        raise HTTPException(status_code=404, detail=f"Execution '{exec_id}' not found")
    if report.promotion_status not in {"NOT_REQUESTED", "REJECTED"}:
        raise HTTPException(
            status_code=409,
            detail=f"profiles.yml is locked while execution '{exec_id}' is '{report.promotion_status}'.",
        )

    try:
        parsed = yaml.safe_load(req.content)
    except yaml.YAMLError as ex:
        raise HTTPException(status_code=422, detail=f"Invalid YAML syntax in profiles.yml: {ex}")
    if not isinstance(parsed, dict) or not parsed:
        raise HTTPException(status_code=422, detail="profiles.yml must be a mapping of profile names to profiles.")
    profiles = {k: v for k, v in parsed.items() if k != "config"}
    for name, profile in profiles.items():
        if not isinstance(profile, dict) or not isinstance(profile.get("outputs"), dict) or not profile["outputs"]:
            raise HTTPException(status_code=422, detail=f"Profile '{name}' must define a non-empty 'outputs' mapping.")
        target = profile.get("target")
        if target is not None and target not in profile["outputs"] and "{{" not in str(target):
            raise HTTPException(status_code=422, detail=f"Profile '{name}' target '{target}' is not defined in outputs.")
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
    req: Optional[PromotionRequest] = None,
    actor: ActorContext = Depends(require_permission("can_request_promotion")),
) -> Dict[str, Any]:
    """Moves a Stage 1-3 verified execution to PENDING_APPROVAL for an admin decision."""
    try:
        report = production_approval_gate.request_promotion(exec_id, actor, note=req.note if req else None)
    except Stage4Error as ex:
        raise _stage4_http(ex)
    return {
        "execution_id": exec_id,
        "promotion_status": report.promotion_status,
        "requested_by": actor.audit_trace(),
    }


@router.post("/stages/executions/{exec_id}/approve-production")
def approve_production_release(
    exec_id: str,
    req: Optional[ApproveProductionRequest] = None,
    actor: ActorContext = Depends(require_permission("can_approve_production")),
) -> Dict[str, Any]:
    """Stage 4 (admin only): approves the release and exports the GitOps PR payload / bundle."""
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
        raise _stage4_http(ex)


@router.post("/stages/executions/{exec_id}/reject-production")
def reject_production_release(
    exec_id: str,
    req: Optional[RejectProductionRequest] = None,
    actor: ActorContext = Depends(require_permission("can_approve_production")),
) -> Dict[str, Any]:
    """Stage 4 (admin only): rejects a pending promotion request."""
    try:
        report = production_approval_gate.reject(exec_id, actor, reason=req.reason if req else None)
    except Stage4Error as ex:
        raise _stage4_http(ex)
    return {"execution_id": exec_id, "promotion_status": report.promotion_status, "rejected_by": actor.audit_trace()}


@router.get("/stages/executions/{exec_id}/audit")
def get_execution_audit_trail(exec_id: str, actor: ActorContext = Depends(get_current_actor)) -> Dict[str, Any]:
    """Returns the Stage 4 audit trail (promotion requests, approvals, profile edits) for an execution."""
    try:
        records = production_approval_gate.audit_trail(exec_id)
    except Stage4Error as ex:
        raise _stage4_http(ex)
    return {"execution_id": exec_id, "count": len(records), "records": records}


@router.get("/stages/workspace-files")
def list_workspace_files(actor: ActorContext = Depends(get_current_actor)) -> Dict[str, Any]:
    """Returns non-binary, human-readable files (YAML, SQL, manifest.json, dbt.log) in the active or test workspace."""
    if _override_workspace_dir and _override_workspace_dir.exists():
        # Captures from the test override directory, filtering noise
        artifacts = artifact_store.capture_artifacts("override_test", _override_workspace_dir)
        return {
            "workspace_dir": str(_override_workspace_dir),
            "files": [a.model_dump() for a in artifacts],
        }

    # Default: returns all stored artifacts from the latest pipeline execution in server memory
    artifacts = artifact_store.get_latest_artifacts()
    latest = execution_store.get_latest()
    if actor.can_view_unmasked_pii or latest is None:
        files = [a.model_dump() for a in artifacts]
    else:
        files = mask_artifacts(artifacts, pii_columns_from_report(latest))
    return {
        "workspace_dir": ":memory:",
        "files": files,
    }
