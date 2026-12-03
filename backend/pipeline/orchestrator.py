from __future__ import annotations
from pathlib import Path
from typing import Any, Dict, Optional

from backend.contracts.planner_schema import PlannerContract
from backend.contracts.result_schema import ExecutionReport, PipelineExecutionResponse
from backend.pipeline.gate_chain import GateChainPipeline


class PipelineOrchestrator:
    """
    Top-level pipeline orchestrator executing Stage 1 -> Stage 2 -> Stage 3
    (Contract Validation -> Graph/Scaffold Synthesis -> 4-CTE SQL, SQLGlot Lint & Live dbt Unit Tests).
    """

    def __init__(self, workspace_dir: Optional[str | Path] = None):
        self.pipeline = GateChainPipeline(workspace_dir=workspace_dir)

    def run_to_stage_2(
        self,
        planner: Optional[PlannerContract] = None,
        raw_planner: Optional[Dict[str, Any]] = None,
        manifest_models: Optional[Dict[str, Any]] = None,
    ) -> PipelineExecutionResponse:
        return self.pipeline.run(
            planner=planner,
            raw_planner=raw_planner,
            manifest_models=manifest_models,
            max_stage=2,
        )

    def run_to_stage_3(
        self,
        planner: Optional[PlannerContract] = None,
        raw_planner: Optional[Dict[str, Any]] = None,
        manifest_models: Optional[Dict[str, Any]] = None,
    ) -> PipelineExecutionResponse:
        return self.pipeline.run(
            planner=planner,
            raw_planner=raw_planner,
            manifest_models=manifest_models,
            max_stage=3,
        )

    def run(
        self,
        planner: Optional[PlannerContract] = None,
        raw_planner: Optional[Dict[str, Any]] = None,
        manifest_models: Optional[Dict[str, Any]] = None,
        max_stage: int = 3,
    ) -> PipelineExecutionResponse:
        return self.pipeline.run(
            planner=planner,
            raw_planner=raw_planner,
            manifest_models=manifest_models,
            max_stage=max_stage,
        )


__all__ = ["PipelineOrchestrator", "PipelineExecutionResponse", "ExecutionReport"]
