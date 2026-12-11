from __future__ import annotations

from pathlib import Path
from typing import Any

from de_agent.contracts.planner_schema import PlannerContract
from de_agent.contracts.result_schema import ExecutionReport, PipelineExecutionResponse
from de_agent.pipeline.gate_chain import GateChainPipeline
from de_agent.security.rbac import ActorContext


class PipelineOrchestrator:
    """
    Top-level pipeline orchestrator executing Stage 1 -> Stage 2 -> Stage 3, straight through or
    one human-approved stage at a time (HITL, see ``de_agent.pipeline.hitl``)
    (Contract Validation -> Graph/Scaffold Synthesis -> warehouse-native 4-CTE SQL, SQL Linter & Live dbt Unit Tests).
    """

    def __init__(self, workspace_dir: str | Path | None = None):
        self.pipeline = GateChainPipeline(workspace_dir=workspace_dir)

    def run_to_stage_2(
        self,
        planner: PlannerContract | None = None,
        raw_planner: dict[str, Any] | None = None,
        manifest_models: dict[str, Any] | None = None,
        actor: ActorContext | None = None,
    ) -> PipelineExecutionResponse:
        return self.pipeline.run(
            planner=planner,
            raw_planner=raw_planner,
            manifest_models=manifest_models,
            max_stage=2,
            actor=actor,
        )

    def run_to_stage_3(
        self,
        planner: PlannerContract | None = None,
        raw_planner: dict[str, Any] | None = None,
        manifest_models: dict[str, Any] | None = None,
        actor: ActorContext | None = None,
    ) -> PipelineExecutionResponse:
        return self.pipeline.run(
            planner=planner,
            raw_planner=raw_planner,
            manifest_models=manifest_models,
            max_stage=3,
            actor=actor,
        )

    def run(
        self,
        planner: PlannerContract | None = None,
        raw_planner: dict[str, Any] | None = None,
        manifest_models: dict[str, Any] | None = None,
        max_stage: int = 3,
        actor: ActorContext | None = None,
        hitl_mode: bool = False,
    ) -> PipelineExecutionResponse:
        """With ``hitl_mode`` only Stage 1 runs now; later stages run as each one is approved."""
        return self.pipeline.run(
            planner=planner,
            raw_planner=raw_planner,
            manifest_models=manifest_models,
            max_stage=max_stage,
            actor=actor,
            hitl_mode=hitl_mode,
        )


__all__ = ["ExecutionReport", "PipelineExecutionResponse", "PipelineOrchestrator"]
