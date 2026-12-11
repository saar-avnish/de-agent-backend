"""Single source of truth for per-stage lifecycle state on an ``ExecutionReport``.

Every code path that changes a report (gate chain, HITL decisions, Stage 4 promotion) calls
``sync_stage_states`` afterwards, so ``stage_states``, ``awaiting_stage_approval``, ``current_stage``
and ``pipeline_status`` can never disagree with the underlying stage traces and approvals.
"""

from __future__ import annotations

from de_agent.contracts.result_schema import ExecutionReport, StageState, StageTrace

STAGE_TITLES = {1: "Contract", 2: "Architecture", 3: "SQL & Tests", 4: "Release"}


def find_stage_trace(report: ExecutionReport, stage: int) -> StageTrace | None:
    if stage == 3 and report.gate_3 is not None:
        return report.gate_3
    if stage == 4:
        return report.gate_4
    prefix = f"Stage {stage}:"
    return next((s for s in report.stages if s.stage_name.startswith(prefix)), None)


def _trace_state(report: ExecutionReport, stage: int) -> StageState:
    trace = find_stage_trace(report, stage)
    if trace is None:
        return "NOT_STARTED"
    if trace.status in {"AWAITING_APPROVAL", "FAILED", "REJECTED"}:
        return trace.status  # type: ignore[return-value]
    if trace.status == "PASSED":
        decision = next((r.decision for r in reversed(report.stage_approvals) if r.stage == stage), None)
        return "APPROVED" if decision == "APPROVED" else "PASSED"
    return "RUNNING"


def _release_state(report: ExecutionReport) -> StageState:
    status = report.promotion_status
    if status == "PENDING_APPROVAL":
        return "AWAITING_APPROVAL"
    if status == "PROMOTED":
        return "APPROVED"
    if status == "REJECTED":
        return "REJECTED"
    if status == "APPROVED":
        return "RUNNING"
    if report.gate_4 is not None and report.gate_4.status == "FAILED":
        return "FAILED"
    return "NOT_STARTED"


def sync_stage_states(report: ExecutionReport) -> ExecutionReport:
    states: dict[str, StageState] = {str(n): _trace_state(report, n) for n in (1, 2, 3)}
    states["4"] = _release_state(report)
    report.stage_states = states

    awaiting = [n for n in (1, 2, 3, 4) if states[str(n)] == "AWAITING_APPROVAL"]
    report.awaiting_stage_approval = awaiting[0] if awaiting else None
    started = [n for n in (1, 2, 3, 4) if states[str(n)] != "NOT_STARTED"]
    report.current_stage = max(started) if started else 1

    core = [states[str(n)] for n in (1, 2, 3)]
    if "FAILED" in core:
        report.pipeline_status = "FAILED"
    elif "REJECTED" in core or report.promotion_status == "REJECTED":
        report.pipeline_status = "REJECTED"
    elif report.promotion_status == "PROMOTED":
        report.pipeline_status = "PROMOTED"
    elif report.awaiting_stage_approval is not None:
        report.pipeline_status = "AWAITING_APPROVAL"
    else:
        report.pipeline_status = "COMPLETED"
    return report


__all__ = ["STAGE_TITLES", "find_stage_trace", "sync_stage_states"]
