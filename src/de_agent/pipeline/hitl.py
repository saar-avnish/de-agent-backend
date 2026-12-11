"""Human-in-the-loop (HITL) stage decisions.

With ``hitl_mode`` the gate chain parks every passing stage as ``AWAITING_APPROVAL``. A decision on
the awaiting stage either rejects it (the run ends ``REJECTED``) or approves it and advances:

    Stage 1 approved -> Stage 2 runs (ephemeral sandbox) -> awaits approval
    Stage 2 approved -> Stage 3 runs (ephemeral sandbox) -> awaits approval
    Stage 3 approved -> promotion requested             -> Stage 4 awaits an admin
    Stage 4 approved -> GitOps release exported         -> PROMOTED

Who may decide (authorization only; identity comes from the upstream proxy headers):

    Stages 1-2: contributor (warehouses it may access, i.e. DuckDB), maintainer, admin
    Stage 3:    maintainer, admin
    Stage 4:    admin
"""

from __future__ import annotations

import threading
from collections import defaultdict
from pathlib import Path
from typing import Literal

from de_agent.contracts.result_schema import ExecutionReport
from de_agent.pipeline.gate_chain import GateChainPipeline
from de_agent.pipeline.stage4_gate import ProductionApprovalGate, Stage4Error, production_approval_gate
from de_agent.pipeline.stage_state import find_stage_trace, sync_stage_states
from de_agent.security.rbac import ActorContext, AuthorizationError
from de_agent.storage.execution_store import ExecutionStore, execution_store

Decision = Literal["approve", "reject"]

STAGE_DECISION_PERMISSION: dict[int, tuple[str, str]] = {
    1: ("can_approve_stage_1", "Requires Contributor, Maintainer or Admin role"),
    2: ("can_approve_stage_2", "Requires Contributor, Maintainer or Admin role"),
    3: ("can_approve_stage_3", "Requires Maintainer or Admin role"),
    4: ("can_approve_stage_4", "Requires Admin role"),
}


class StageDecisionError(Exception):
    """Domain error carrying the HTTP status the API layer should map it to."""

    def __init__(self, status_code: int, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.message = message


class StageDecisionService:
    def __init__(
        self,
        executions: ExecutionStore = execution_store,
        gate: ProductionApprovalGate = production_approval_gate,
    ):
        self.executions = executions
        self.gate = gate
        self._locks: defaultdict[str, threading.Lock] = defaultdict(threading.Lock)
        self._locks_guard = threading.Lock()

    def _lock_for(self, exec_id: str) -> threading.Lock:
        with self._locks_guard:
            return self._locks[exec_id]

    @staticmethod
    def authorize(actor: ActorContext, report: ExecutionReport, stage: int) -> None:
        permission, message = STAGE_DECISION_PERMISSION[stage]
        if not actor.has_permission(permission):
            raise AuthorizationError(f"{message} to decide Stage {stage} (caller role: '{actor.role.value}').")
        actor.assert_domain_access(report.domain)
        if stage in (1, 2):
            actor.assert_warehouse_access(report.warehouse)

    def decide(
        self,
        exec_id: str,
        stage: int,
        decision: Decision,
        actor: ActorContext,
        note: str | None = None,
        target_branch: str | None = None,
        workspace_dir: str | Path | None = None,
    ) -> ExecutionReport:
        if stage not in STAGE_DECISION_PERMISSION:
            raise StageDecisionError(422, f"Stage must be 1-4, got {stage}.")
        with self._lock_for(exec_id):
            report = self.executions.get(exec_id)
            if report is None:
                raise StageDecisionError(404, f"Execution '{exec_id}' not found")
            self.authorize(actor, report, stage)

            sync_stage_states(report)
            if report.awaiting_stage_approval != stage:
                awaiting = report.awaiting_stage_approval
                raise StageDecisionError(
                    409,
                    f"Stage {stage} is '{report.stage_states.get(str(stage))}', not awaiting approval "
                    + (f"(Stage {awaiting} is)." if awaiting else "(no stage is awaiting approval)."),
                )

            try:
                if stage == 4:
                    report = self._decide_release(exec_id, decision, actor, note, target_branch)
                elif decision == "reject":
                    report = self._reject_stage(report, stage, actor, note)
                elif stage == 3:
                    # The promotion request records the Stage 3 sign-off and parks Stage 4 for an admin.
                    report = self.gate.request_promotion(exec_id, actor, note=note)
                else:
                    report = self._approve_and_advance(report, stage, actor, note, workspace_dir)
            except Stage4Error as ex:
                raise StageDecisionError(ex.status_code, ex.message) from ex

            self.gate.audit_log.record(
                exec_id,
                "STAGE_APPROVED" if decision == "approve" else "STAGE_REJECTED",
                actor.audit_trace(),
                report.promotion_status,
                {"stage": stage, "note": note, "pipeline_status": report.pipeline_status},
            )
            return report

    # ------------------------------------------------------------------ internals

    def _reject_stage(
        self, report: ExecutionReport, stage: int, actor: ActorContext, note: str | None
    ) -> ExecutionReport:
        trace = find_stage_trace(report, stage)
        if trace is not None:
            trace.status = "REJECTED"
            trace.success = False
        report.success = False
        self.gate.record_decision(report, stage, "REJECTED", actor, note)
        sync_stage_states(report)
        self.executions.update(report)
        return report

    def _approve_and_advance(
        self,
        report: ExecutionReport,
        stage: int,
        actor: ActorContext,
        note: str | None,
        workspace_dir: str | Path | None,
    ) -> ExecutionReport:
        trace = find_stage_trace(report, stage)
        if trace is not None:
            trace.status = "PASSED"
        self.gate.record_decision(report, stage, "APPROVED", actor, note)
        sync_stage_states(report)
        self.executions.update(report)
        try:
            return GateChainPipeline(workspace_dir=workspace_dir).resume(report, stage + 1, actor)
        except ValueError as ex:
            raise StageDecisionError(409, str(ex)) from ex

    def _decide_release(
        self,
        exec_id: str,
        decision: Decision,
        actor: ActorContext,
        note: str | None,
        target_branch: str | None,
    ) -> ExecutionReport:
        if decision == "reject":
            return self.gate.reject(exec_id, actor, reason=note)
        self.gate.approve_and_export(
            exec_id, actor, base_branch=(target_branch or "main").strip() or "main", comment=note
        )
        report = self.executions.get(exec_id)
        assert report is not None
        return report


stage_decision_service = StageDecisionService()

__all__ = ["STAGE_DECISION_PERMISSION", "StageDecisionError", "StageDecisionService", "stage_decision_service"]
