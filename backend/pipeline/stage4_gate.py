"""Stage 4: RBAC Production Approval & GitOps Release Gate.

Unlike Stages 1-3 this gate does not run inside the request that synthesizes the project:
it acts on a stored, verified execution through an explicit two-person workflow

    NOT_REQUESTED/REJECTED --request (admin|maintainer)--> PENDING_APPROVAL
    PENDING_APPROVAL --approve (admin)--> APPROVED --GitOps export--> PROMOTED
    PENDING_APPROVAL --reject (admin)--> REJECTED

Every transition is written to the Stage 4 audit log.
"""
from __future__ import annotations

import base64
import threading
import time
from typing import Any, Dict, List, Optional

from agent.synthesizer.gitops_exporter import GitOpsExporter, GitOpsExportError, ReleaseApproval
from backend.contracts.result_schema import ExecutionReport, StageTrace, current_utc_iso
from backend.security.rbac import ActorContext
from backend.storage.artifact_store import BaseArtifactStore, artifact_store
from backend.storage.execution_store import ExecutionStore, Stage4AuditLog, execution_store, stage4_audit_log

STAGE_4_NAME = "Stage 4: Production Approval & GitOps Release Gate"


class Stage4Error(Exception):
    """Domain error carrying the HTTP status the API layer should map it to."""

    def __init__(self, status_code: int, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.message = message


class ProductionApprovalGate:
    REQUESTABLE_FROM = {"NOT_REQUESTED", "REJECTED"}

    def __init__(
        self,
        executions: ExecutionStore = execution_store,
        artifacts: BaseArtifactStore = artifact_store,
        audit_log: Stage4AuditLog = stage4_audit_log,
    ):
        self.executions = executions
        self.artifacts = artifacts
        self.audit_log = audit_log
        self._transition_lock = threading.Lock()

    # ------------------------------------------------------------------ helpers

    def _get_report(self, exec_id: str) -> ExecutionReport:
        report = self.executions.get(exec_id)
        if report is None:
            raise Stage4Error(404, f"Execution '{exec_id}' not found")
        return report

    def _last_request(self, exec_id: str) -> Optional[Dict[str, Any]]:
        requests = [r for r in self.audit_log.list(exec_id) if r.action == "PROMOTION_REQUESTED"]
        return requests[-1].model_dump() if requests else None

    # ------------------------------------------------------------------ transitions

    def request_promotion(self, exec_id: str, actor: ActorContext, note: Optional[str] = None) -> ExecutionReport:
        with self._transition_lock:
            report = self._get_report(exec_id)
            if report.promotion_status not in self.REQUESTABLE_FROM:
                raise Stage4Error(
                    409,
                    f"Execution '{exec_id}' is '{report.promotion_status}'; promotion can only be requested "
                    f"from {sorted(self.REQUESTABLE_FROM)}.",
                )
            try:
                GitOpsExporter.assert_releasable(report.model_dump())
            except GitOpsExportError as ex:
                raise Stage4Error(422, f"{ex} Run the pipeline to Stage 3 successfully before requesting promotion.")

            report.promotion_status = "PENDING_APPROVAL"
            self.executions.update(report)
            self.audit_log.record(
                exec_id, "PROMOTION_REQUESTED", actor.audit_trace(), report.promotion_status, {"note": note}
            )
            return report

    def reject(self, exec_id: str, actor: ActorContext, reason: Optional[str] = None) -> ExecutionReport:
        with self._transition_lock:
            report = self._get_report(exec_id)
            if report.promotion_status != "PENDING_APPROVAL":
                raise Stage4Error(409, f"Execution '{exec_id}' is '{report.promotion_status}', not PENDING_APPROVAL.")
            report.promotion_status = "REJECTED"
            self.executions.update(report)
            self.audit_log.record(exec_id, "REJECTED", actor.audit_trace(), report.promotion_status, {"reason": reason})
            return report

    def approve_and_export(
        self,
        exec_id: str,
        actor: ActorContext,
        target_warehouse: Optional[str] = None,
        export_format: str = "pr",
        base_branch: str = "main",
        comment: Optional[str] = None,
    ) -> Dict[str, Any]:
        with self._transition_lock:
            report = self._get_report(exec_id)
            if report.promotion_status != "PENDING_APPROVAL":
                raise Stage4Error(
                    409,
                    f"Execution '{exec_id}' is '{report.promotion_status}'; only PENDING_APPROVAL executions "
                    f"can be approved. Request promotion first.",
                )

            start = time.time()
            approved_at = current_utc_iso()
            request = self._last_request(exec_id) or {}
            approval = ReleaseApproval(
                approved_by=actor.user_id,
                role=actor.role.value,
                timestamp=approved_at,
                email=actor.email,
                upstream_layers=actor.upstream_layers,
                requested_by=request.get("actor_id"),
                requested_role=request.get("actor_role"),
                comment=comment,
            )

            report.promotion_status = "APPROVED"
            self.audit_log.record(
                exec_id, "PRODUCTION_APPROVED", actor.audit_trace(), report.promotion_status, {"comment": comment}
            )

            stored = self.artifacts.get_artifacts(exec_id)
            override = next((a.content for a in stored if a.path == "profiles.yml" and a.custom_override), None)
            trace = StageTrace(stage_name=STAGE_4_NAME, status="RUNNING", success=False, started_at=approved_at)

            try:
                bundle = GitOpsExporter(base_branch=base_branch).build_release(
                    report=report.model_dump(),
                    artifacts=[a.model_dump() for a in stored],
                    approval=approval,
                    target_warehouse=target_warehouse,
                    profiles_override=override,
                )
            except GitOpsExportError as ex:
                # Export problems are not an approval decision: return to PENDING so it can be retried.
                trace.status, trace.errors = "FAILED", [str(ex)]
                trace.completed_at = current_utc_iso()
                trace.duration_ms = round((time.time() - start) * 1000, 2)
                trace.details = {"approval": approval.model_dump(), "actor": actor.audit_trace()}
                report.gate_4 = trace
                report.promotion_status = "PENDING_APPROVAL"
                self.executions.update(report)
                self.audit_log.record(
                    exec_id, "PROMOTION_FAILED", actor.audit_trace(), report.promotion_status, {"error": str(ex)}
                )
                raise Stage4Error(422, f"GitOps release export failed: {ex}")

            trace.status = "PASSED"
            trace.success = True
            trace.completed_at = current_utc_iso()
            trace.duration_ms = round((time.time() - start) * 1000, 2)
            trace.details = {
                "actor": actor.audit_trace(),
                "approval": approval.model_dump(),
                "target_warehouse": bundle.target_warehouse,
                "profiles_source": bundle.profiles_source,
                "bundle_sha256": bundle.bundle_sha256,
                "export_format": export_format,
                "pull_request": bundle.pull_request.model_dump(),
            }
            report.gate_4 = trace
            report.stages = [s for s in report.stages if s.stage_name != STAGE_4_NAME] + [trace]
            report.promotion_status = "PROMOTED"
            self.executions.update(report)
            self.audit_log.record(
                exec_id,
                "PROMOTED",
                actor.audit_trace(),
                report.promotion_status,
                {
                    "branch_name": bundle.pull_request.branch_name,
                    "commit_sha": bundle.pull_request.commit_sha,
                    "bundle_sha256": bundle.bundle_sha256,
                    "target_warehouse": bundle.target_warehouse,
                },
            )

            payload: Dict[str, Any] = {
                "execution_id": exec_id,
                "promotion_status": report.promotion_status,
                "gate_4": trace.model_dump(),
                "release": bundle.summary(),
                "pull_request": bundle.pull_request.model_dump(),
                "files": bundle.files,
            }
            if export_format == "zip":
                payload["bundle_zip_base64"] = base64.b64encode(bundle.to_zip_bytes()).decode("ascii")
                payload["bundle_zip_name"] = f"{bundle.project_name}_{exec_id}.zip"
            return payload

    def audit_trail(self, exec_id: str) -> List[Dict[str, Any]]:
        self._get_report(exec_id)
        return [r.model_dump() for r in self.audit_log.list(exec_id)]


production_approval_gate = ProductionApprovalGate()

__all__ = ["ProductionApprovalGate", "Stage4Error", "STAGE_4_NAME", "production_approval_gate"]
