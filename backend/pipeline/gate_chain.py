from __future__ import annotations
import tempfile
import time
import uuid
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field

from backend.contracts.planner_schema import PlannerContract
from backend.contracts.result_schema import ExecutionReport, StageTrace
from agent.analyzer.dag_sorter import DagSorter
from agent.analyzer.blast_radius import BlastRadiusAnalyzer
from agent.analyzer.dry_checker import DryGrainChecker
from agent.synthesizer.project_scaffolder import ProjectScaffolder
from agent.synthesizer.sql_generator import SqlGenerator
from agent.synthesizer.sql_linter import SqlLinter
from backend.dbt_runtime.dbt_adapter import CLOUD_WAREHOUSES, DbtAdapter
from agent.loop.stage2_repair_agent import Stage2RepairAgent
from backend.storage.artifact_store import artifact_store
from backend.storage.execution_store import execution_store
from backend.security.rbac import ActorContext, AuthorizationError


class PipelineContext(BaseModel):
    execution_id: str
    planner: Optional[PlannerContract] = None
    raw_planner: Optional[Dict[str, Any]] = None
    workspace_dir: str
    manifest_models: Optional[Dict[str, Any]] = None
    report: ExecutionReport
    actor: ActorContext = Field(default_factory=ActorContext.system)


class GateHandler(ABC):
    """Abstract handler in the GoF Chain of Responsibility."""

    def __init__(self):
        self._next_handler: Optional[GateHandler] = None

    def set_next(self, handler: GateHandler) -> GateHandler:
        self._next_handler = handler
        return handler

    @abstractmethod
    def handle(self, ctx: PipelineContext) -> None:
        """Processes the stage gate. If failed, records trace and short-circuits."""
        pass

    def pass_to_next(self, ctx: PipelineContext) -> None:
        if not ctx.report.short_circuited and self._next_handler:
            self._next_handler.handle(ctx)


class ContractGateHandler(GateHandler):
    """Stage 1: Pydantic v2 input contract gate validating schemas, prefixes, Kimball rules, and PII governance."""

    def handle(self, ctx: PipelineContext) -> None:
        start_time = time.time()
        stage_trace = StageTrace(
            stage_name="Stage 1: Pydantic v2 Contract & PII Gate",
            status="RUNNING",
            success=False,
        )

        try:
            if ctx.planner is None:
                if ctx.raw_planner is None:
                    raise ValueError("No planner configuration provided to pipeline.")
                ctx.planner = PlannerContract.model_validate(ctx.raw_planner)

            # RBAC scope checks on the validated contract. AuthorizationError (403) is re-raised
            # below rather than recorded as a failed stage: nothing is synthesized for the caller.
            ctx.actor.assert_domain_access(ctx.planner.domain)
            ctx.actor.assert_warehouse_access(ctx.planner.warehouse)

            # Summarize PII columns for governance compliance
            pii_columns = [
                {"model": m.name, "column": c.name, "pii_type": c.pii_type}
                for m in ctx.planner.models
                for c in m.columns
                if c.is_pii
            ]

            duration_ms = (time.time() - start_time) * 1000
            stage_trace.status = "PASSED"
            stage_trace.success = True
            stage_trace.duration_ms = round(duration_ms, 2)
            stage_trace.details = {
                "project_name": ctx.planner.project_name,
                "domain": ctx.planner.domain,
                "models_count": len(ctx.planner.models),
                "sources_count": len(ctx.planner.sources),
                "pii_columns_detected": len(pii_columns),
                "pii_governance": pii_columns,
            }
            ctx.report.stages.append(stage_trace)
            self.pass_to_next(ctx)

        except AuthorizationError:
            raise
        except Exception as ex:
            duration_ms = (time.time() - start_time) * 1000
            stage_trace.status = "FAILED"
            stage_trace.success = False
            stage_trace.duration_ms = round(duration_ms, 2)
            stage_trace.errors = [str(ex)]
            ctx.report.stages.append(stage_trace)
            ctx.report.short_circuited = True
            ctx.report.success = False


class GraphAndDbtGateHandler(GateHandler):
    """Stage 2: Graph Analysis, GoF Strategy/Scaffold Synthesis, and Bounded Self-Healing dbt parse."""

    def __init__(self):
        super().__init__()
        self.dag_sorter = DagSorter()
        self.blast_analyzer = BlastRadiusAnalyzer()
        self.dry_checker = DryGrainChecker()

    def handle(self, ctx: PipelineContext) -> None:
        start_time = time.time()
        stage_trace = StageTrace(
            stage_name="Stage 2: Graph, Strategy & dbt Synthesis Gate",
            status="RUNNING",
            success=False,
        )

        try:
            planner = ctx.planner
            if not planner:
                raise ValueError("Stage 2 requires a valid PlannerContract from Stage 1.")

            # 1. Kahn's DAG Sorter & Cycle Detection
            topological_order = self.dag_sorter.sort(
                planner.models,
                sources=planner.sources,
                manifest_models=ctx.manifest_models,
            )

            # 2. Kimball DRY Grain Checking
            self.dry_checker.validate(planner.models)

            # 3. Blast Radius & Breaking Schema Check (hydrating manifest from backend storage when omitted)
            latest_manifest = artifact_store.get_latest_manifest() if ctx.manifest_models is None else None
            blast_report = self.blast_analyzer.evaluate(
                planner.models,
                ctx.manifest_models,
                latest_manifest=latest_manifest,
            )

            # 4. Scaffolding & YAML / TDD Synthesis (delegated cleanly to ProjectScaffolder)
            # Cloud warehouses whose dbt adapter plugin is not installed locally are parsed with a
            # local DuckDB profile (dbt parse never connects); SQL stays warehouse-native.
            target_warehouse = (planner.warehouse or "duckdb").strip().lower()
            parse_mode = "native"
            parse_warehouse = target_warehouse
            if target_warehouse in CLOUD_WAREHOUSES and not DbtAdapter.adapter_installed(target_warehouse):
                parse_mode = "offline-duckdb-profile"
                parse_warehouse = "duckdb"
            scaffolder = ProjectScaffolder(workspace_dir=ctx.workspace_dir)
            scaffold_result = scaffolder.scaffold(planner, profile_warehouse=parse_warehouse)

            # 5. dbt parse validation & Bounded Self-Healing Loop
            adapter = DbtAdapter(project_dir=ctx.workspace_dir, profiles_dir=ctx.workspace_dir)
            repair_agent = Stage2RepairAgent(workspace_dir=ctx.workspace_dir, adapter=adapter)
            healing_report = repair_agent.execute_and_heal()

            duration_ms = (time.time() - start_time) * 1000

            if healing_report.succeeded:
                stage_trace.status = "PASSED"
                stage_trace.success = True
                stage_trace.duration_ms = round(duration_ms, 2)
                stage_trace.details = {
                    "topological_order": topological_order,
                    "scaffold_result": scaffold_result,
                    "blast_radius": blast_report.model_dump(),
                    "healing_attempts": healing_report.total_attempts,
                    "parse_output": healing_report.final_output,
                    "target_warehouse": target_warehouse,
                    "dbt_parse_mode": parse_mode,
                }
                ctx.report.artifacts = {
                    "workspace_dir": str(ctx.workspace_dir),
                    "created_files": scaffold_result["created_files"],
                    "topological_order": topological_order,
                }
                ctx.report.stages.append(stage_trace)
                ctx.report.success = True
                self.pass_to_next(ctx)
            else:
                stage_trace.status = "FAILED"
                stage_trace.success = False
                stage_trace.duration_ms = round(duration_ms, 2)
                stage_trace.errors = [healing_report.final_output]
                stage_trace.details = {
                    "healing_report": healing_report.model_dump()
                }
                ctx.report.stages.append(stage_trace)
                ctx.report.short_circuited = True
                ctx.report.success = False

        except Exception as ex:
            duration_ms = (time.time() - start_time) * 1000
            stage_trace.status = "FAILED"
            stage_trace.success = False
            stage_trace.duration_ms = round(duration_ms, 2)
            stage_trace.errors = [str(ex)]
            ctx.report.stages.append(stage_trace)
            ctx.report.short_circuited = True
            ctx.report.success = False


class SqlExecutionGateHandler(GateHandler):
    """Stage 3: warehouse-native CTE SQL synthesis, pure-Python SQL linting and dbt unit tests.

    DuckDB: `dbt compile` + sandbox seeding + `dbt test --select test_type:unit`.
    BigQuery / Snowflake: `dbt parse` + SqlLinter over the generated warehouse-native SQL.
    """

    def __init__(self):
        super().__init__()
        self.sql_generator = SqlGenerator()
        self.sql_linter = SqlLinter()

    @staticmethod
    def _find_compiled_sql(workspace_dir: Path, project_name: str, folder: str, model_name: str) -> Optional[str]:
        direct = workspace_dir / "target" / "compiled" / project_name / "models" / folder / f"{model_name}.sql"
        if direct.exists():
            return direct.read_text(encoding="utf-8")
        compiled_base = workspace_dir / "target" / "compiled"
        if compiled_base.exists():
            matches = list(compiled_base.rglob(f"{model_name}.sql"))
            if matches:
                return matches[0].read_text(encoding="utf-8")
        return None

    def handle(self, ctx: PipelineContext) -> None:
        start_time = time.time()
        stage_trace = StageTrace(
            stage_name="Stage 3: SQL Synthesis, SQL Linter & dbt Unit Tests",
            status="RUNNING",
            success=False,
        )

        try:
            planner = ctx.planner
            if not planner:
                raise ValueError("Stage 3 requires a valid PlannerContract from Stage 1.")

            workspace_path = Path(ctx.workspace_dir)
            errors: List[str] = []

            # 1. Generate 4-stage CTE SQL models and write them over Stage 2 skeletons
            generated_sql_map = self.sql_generator.generate_project_sql(planner)
            generated_sql_files: List[str] = []
            for model in planner.models:
                folder = ProjectScaffolder.LAYER_FOLDER_MAP.get(model.layer, model.layer.value)
                sql_path = workspace_path / "models" / folder / f"{model.name}.sql"
                sql_path.parent.mkdir(parents=True, exist_ok=True)
                sql_path.write_text(generated_sql_map[model.name], encoding="utf-8")
                generated_sql_files.append(f"models/{folder}/{model.name}.sql")

            # 2. Parse & compile generated SQL inside sandbox (dbt compile runs parse + compiles SQL in one pass)
            adapter = DbtAdapter(project_dir=workspace_path, profiles_dir=workspace_path)
            warehouse = (planner.warehouse or "duckdb").strip().lower()

            compile_res = None
            compiled_sql_map: Dict[str, str] = {}
            manifest_ready = False

            if warehouse == "duckdb":
                compile_res = adapter.compile()
                manifest_ready = compile_res.success
                if not compile_res.success:
                    errors.append(f"dbt compile failed: {compile_res.error_summary or compile_res.stderr}")
                for model in planner.models:
                    folder = ProjectScaffolder.LAYER_FOLDER_MAP.get(model.layer, model.layer.value)
                    compiled_text = self._find_compiled_sql(workspace_path, planner.project_name, folder, model.name)
                    if compiled_text is not None:
                        compiled_sql_map[model.name] = compiled_text
            else:
                parse_res = adapter.parse()
                manifest_ready = parse_res.success
                if not parse_res.success:
                    errors.append(f"dbt parse after CTE synthesis failed: {parse_res.error_summary or parse_res.stderr}")

            # 3. Pure-Python SQL linting (structure, balanced parens, NO_SELECT_STAR in gold/platinum)
            sql_to_lint = {
                m.name: compiled_sql_map.get(m.name, generated_sql_map[m.name])
                for m in planner.models
            }
            model_layer_map = {m.name: m.layer.value for m in planner.models}
            lint_report = self.sql_linter.lint_models(
                sql_to_lint,
                model_layer_map,
                target_dialect=warehouse,
            )
            if not lint_report.passed:
                for violation in lint_report.violations:
                    errors.append(f"[{violation.rule}] {violation.model_name}: {violation.message}")

            # 4. Seed sandbox.duckdb schemas & execute `dbt test --select test_type:unit`
            seed_info: Dict[str, Any] = {"seeded_tables": 0, "tables": []}
            ut_summary: Dict[str, Any] = {
                "total": 0,
                "passed": 0,
                "failed": 0,
                "error": 0,
                "skipped": 0,
                "results": [],
            }
            unit_test_res = None

            if manifest_ready and warehouse == "duckdb":
                seed_info = adapter.seed_sandbox_schemas(planner=planner)
                unit_test_res = adapter.run_unit_tests()
                ut_summary = adapter.parse_unit_test_results()
                if not unit_test_res.success or ut_summary["failed"] > 0 or ut_summary["error"] > 0:
                    failing_details = [
                        f"Unit test '{r['name']}' ({r['status']}): {r['message']}"
                        for r in ut_summary.get("results", [])
                        if r.get("status") in {"fail", "error"}
                    ]
                    if failing_details:
                        errors.extend(failing_details)
                    else:
                        errors.append(
                            unit_test_res.error_summary
                            or unit_test_res.stderr
                            or unit_test_res.stdout
                            or "dbt unit test execution failed."
                        )

            duration_ms = round((time.time() - start_time) * 1000, 2)
            stage_success = len(errors) == 0

            stage_trace.status = "PASSED" if stage_success else "FAILED"
            stage_trace.success = stage_success
            stage_trace.duration_ms = duration_ms
            stage_trace.errors = errors
            stage_trace.details = {
                "target_dialect": warehouse,
                "dbt_validation": "compile+unit-tests" if warehouse == "duckdb" else "parse+lint",
                "generated_sql_files": generated_sql_files,
                "generated_sql": generated_sql_map,
                "compiled_sql": compiled_sql_map,
                "lint_passed": lint_report.passed,
                "lint_models_checked": lint_report.models_checked,
                "lint_violations": [v.model_dump() for v in lint_report.violations],
                "compile_success": compile_res.success if compile_res is not None else None,
                "compile_output": compile_res.stdout if compile_res is not None else "",
                "sandbox_seeded_tables": seed_info.get("seeded_tables", 0),
                "unit_tests": ut_summary,
                "unit_test_command": unit_test_res.command if unit_test_res is not None else "skipped",
                "unit_test_output": (
                    unit_test_res.stdout
                    if unit_test_res is not None
                    else f"DuckDB unit tests skipped for non-DuckDB warehouse '{warehouse}'."
                ),
            }

            ctx.report.gate_3 = stage_trace
            ctx.report.stages.append(stage_trace)

            if stage_success:
                ctx.report.success = True
                self.pass_to_next(ctx)
            else:
                ctx.report.short_circuited = True
                ctx.report.success = False

        except Exception as ex:
            duration_ms = round((time.time() - start_time) * 1000, 2)
            stage_trace.status = "FAILED"
            stage_trace.success = False
            stage_trace.duration_ms = duration_ms
            stage_trace.errors = [str(ex)]
            ctx.report.gate_3 = stage_trace
            ctx.report.stages.append(stage_trace)
            ctx.report.short_circuited = True
            ctx.report.success = False


class GateChainPipeline:
    """Orchestrator linking Stage 1 -> Stage 2 (-> Stage 3) in a GoF Chain of Responsibility."""

    def __init__(self, workspace_dir: Optional[str | Path] = None):
        self.workspace_dir = str(Path(workspace_dir).resolve()) if workspace_dir else None

    def run(
        self,
        planner: Optional[PlannerContract] = None,
        raw_planner: Optional[Dict[str, Any]] = None,
        manifest_models: Optional[Dict[str, Any]] = None,
        max_stage: int = 2,
        actor: Optional[ActorContext] = None,
    ) -> ExecutionReport:
        """
        :param actor: the authorized caller. HTTP routes always pass the request's actor; direct
            in-process callers default to ``ActorContext.system()``. Raises AuthorizationError (403)
            when the actor may not touch the planner's domain or warehouse.
        """
        actor = actor or ActorContext.system()
        execution_id = f"exec_{uuid.uuid4().hex[:8]}"
        project_name = planner.project_name if planner else (raw_planner.get("project_name") if raw_planner else "unknown")
        domain = planner.domain if planner else (raw_planner.get("domain") if raw_planner else None)

        report = ExecutionReport(
            execution_id=execution_id,
            project_name=project_name,
            domain=str(domain).lower() if domain else None,
            success=False,
            short_circuited=False,
            actor=actor.audit_trace(),
        )

        def _execute_in_sandbox(active_dir: str) -> ExecutionReport:
            ctx = PipelineContext(
                execution_id=execution_id,
                planner=planner,
                raw_planner=raw_planner,
                workspace_dir=active_dir,
                manifest_models=manifest_models,
                report=report,
                actor=actor,
            )

            # Build Chain of Responsibility: Stage 1 -> Stage 2 (-> Stage 3)
            contract_gate = ContractGateHandler()
            graph_dbt_gate = GraphAndDbtGateHandler()
            contract_gate.set_next(graph_dbt_gate)
            if max_stage >= 3:
                sql_exec_gate = SqlExecutionGateHandler()
                graph_dbt_gate.set_next(sql_exec_gate)

            # Execute chain starting at Stage 1
            contract_gate.handle(ctx)

            # Attribute every executed stage to the caller (who ran it, through which upstream hops).
            actor_trace = actor.audit_trace()
            for stage in ctx.report.stages:
                stage.details["actor"] = actor_trace

            # Capture all synthesized artifacts into artifact_store before sandbox teardown
            captured = artifact_store.capture_artifacts(execution_id, active_dir)
            ctx.report.artifacts["captured_count"] = len(captured)
            ctx.report.artifacts["captured_files"] = [c.path for c in captured]

            # Save report to server-side execution store
            execution_store.save(ctx.report)
            return ctx.report

        if self.workspace_dir:
            return _execute_in_sandbox(self.workspace_dir)
        else:
            with tempfile.TemporaryDirectory(prefix=f"de_agent_{execution_id}_") as temp_dir:
                return _execute_in_sandbox(temp_dir)
