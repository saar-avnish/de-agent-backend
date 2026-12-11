from __future__ import annotations

import tempfile
import time
import uuid
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from de_agent.agent.analyzer.blast_radius import BlastRadiusAnalyzer
from de_agent.agent.analyzer.dag_sorter import DagSorter
from de_agent.agent.analyzer.dry_checker import DryGrainChecker
from de_agent.agent.loop.stage2_repair_agent import Stage2RepairAgent
from de_agent.agent.synthesizer.materialization_strategy import MaterializationRouter
from de_agent.agent.synthesizer.project_scaffolder import ProjectScaffolder
from de_agent.agent.synthesizer.schedule_generator import ScheduleGenerator
from de_agent.agent.synthesizer.sql_generator import SqlGenerator
from de_agent.agent.synthesizer.sql_linter import SqlLinter
from de_agent.contracts.planner_schema import PlannerContract
from de_agent.contracts.result_schema import ExecutionReport, StageTrace
from de_agent.dbt_runtime.dbt_adapter import CLOUD_WAREHOUSES, DbtAdapter
from de_agent.pipeline.stage_state import find_stage_trace, sync_stage_states
from de_agent.security.rbac import ActorContext, AuthorizationError
from de_agent.storage.artifact_store import artifact_store
from de_agent.storage.execution_store import ExecutionState, execution_store

# Workspace paths that are runtime by-products: never snapshotted for HITL resumption.
_SNAPSHOT_EXCLUDED_PREFIXES = ("target/", "logs/", "dbt_packages/")
_SNAPSHOT_EXCLUDED_SUFFIXES = (".duckdb", ".duckdb.wal", ".wal", ".msgpack", ".user.yml", ".pyc")
SCHEDULE_ARTIFACT_PREFIXES = ("dags/", ".github/workflows/")
# Absolute sandbox paths (e.g. the DuckDB path in profiles.yml) are stored as this token and
# re-pointed at the next stage's fresh sandbox on resume.
WORKSPACE_TOKEN = "__DE_AGENT_WORKSPACE__"


class PipelineContext(BaseModel):
    execution_id: str
    planner: PlannerContract | None = None
    raw_planner: dict[str, Any] | None = None
    workspace_dir: str
    manifest_models: dict[str, Any] | None = None
    report: ExecutionReport
    actor: ActorContext = Field(default_factory=ActorContext.system)
    hitl_mode: bool = False


class GateHandler(ABC):
    """Abstract handler in the GoF Chain of Responsibility."""

    stage_number: int = 0

    def __init__(self):
        self._next_handler: GateHandler | None = None

    def set_next(self, handler: GateHandler) -> GateHandler:
        self._next_handler = handler
        return handler

    @abstractmethod
    def handle(self, ctx: PipelineContext) -> None:
        """Processes the stage gate. If failed, records trace and short-circuits."""
        pass

    def pass_to_next(self, ctx: PipelineContext) -> None:
        """Continues the chain, or (HITL) parks the stage that just passed for human sign-off."""
        if ctx.report.short_circuited:
            return
        if ctx.hitl_mode:
            trace = find_stage_trace(ctx.report, self.stage_number)
            if trace is not None and trace.status == "PASSED":
                trace.status = "AWAITING_APPROVAL"
            return
        if self._next_handler:
            self._next_handler.handle(ctx)


class ContractGateHandler(GateHandler):
    """Stage 1: Pydantic v2 input contract gate validating schemas, prefixes, Kimball rules, and PII governance."""

    stage_number = 1

    def __init__(self):
        super().__init__()
        self.schedule_generator = ScheduleGenerator()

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
            ctx.report.warehouse = (ctx.planner.warehouse or "duckdb").strip().lower()

            # Schedule-as-Code: cron syntax, timezone and the sub-5-minute cost guardrail.
            schedule_checks = self.schedule_generator.validate_all(ctx.planner)
            ctx.report.schedule_previews = [s.model_dump() for s in schedule_checks]
            invalid = [s for s in schedule_checks if not s.valid]
            if invalid:
                raise ValueError("Invalid schedule(s): " + "; ".join(f"'{s.name}': {s.error}" for s in invalid))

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
                "schedules_count": len(schedule_checks),
                "schedules": ctx.report.schedule_previews,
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

    stage_number = 2

    def __init__(self):
        super().__init__()
        self.schedule_generator = ScheduleGenerator()
        self.router = MaterializationRouter()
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
                # 6. Schedule-as-Code: Airflow DAGs / GitHub Actions workflows ship with the dbt project.
                schedule_files = self.schedule_generator.generate(planner)
                for rel_path, content in schedule_files.items():
                    target = Path(ctx.workspace_dir) / rel_path
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_text(content, encoding="utf-8")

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
                    "materializations": [
                        {
                            "model": m.name,
                            "layer": m.layer.value,
                            "materialization": self.router.resolve_strategy(m).materialization_name,
                        }
                        for m in planner.models
                    ],
                    "schedule_files": sorted(schedule_files),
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
                stage_trace.details = {"healing_report": healing_report.model_dump()}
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

    stage_number = 3

    def __init__(self):
        super().__init__()
        self.sql_generator = SqlGenerator()
        self.sql_linter = SqlLinter()

    @staticmethod
    def _find_compiled_sql(workspace_dir: Path, project_name: str, folder: str, model_name: str) -> str | None:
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
            errors: list[str] = []

            # 1. Generate 4-stage CTE SQL models and write them over Stage 2 skeletons
            generated_sql_map = self.sql_generator.generate_project_sql(planner)
            generated_sql_files: list[str] = []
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
            compiled_sql_map: dict[str, str] = {}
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
                    errors.append(
                        f"dbt parse after CTE synthesis failed: {parse_res.error_summary or parse_res.stderr}"
                    )

            # 3. Pure-Python SQL linting (structure, balanced parens, NO_SELECT_STAR in gold/platinum)
            sql_to_lint = {m.name: compiled_sql_map.get(m.name, generated_sql_map[m.name]) for m in planner.models}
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
            seed_info: dict[str, Any] = {"seeded_tables": 0, "tables": []}
            ut_summary: dict[str, Any] = {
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
    """Runs the Stage 1 -> 2 -> 3 Chain of Responsibility, straight through or one HITL stage at a time.

    Every stage executes inside an ephemeral sandbox (``tempfile.TemporaryDirectory``) that is wiped
    when the stage finishes. For HITL resumption the validated planner and a text snapshot of the
    workspace are kept in ``execution_store`` so the next stage can rebuild its sandbox exactly.
    """

    STAGE_HANDLERS: dict[int, type[GateHandler]] = {
        1: ContractGateHandler,
        2: GraphAndDbtGateHandler,
        3: SqlExecutionGateHandler,
    }

    def __init__(self, workspace_dir: str | Path | None = None):
        self.workspace_dir = str(Path(workspace_dir).resolve()) if workspace_dir else None

    def run(
        self,
        planner: PlannerContract | None = None,
        raw_planner: dict[str, Any] | None = None,
        manifest_models: dict[str, Any] | None = None,
        max_stage: int = 2,
        actor: ActorContext | None = None,
        hitl_mode: bool = False,
    ) -> ExecutionReport:
        """
        :param actor: the authorized caller. HTTP routes always pass the request's actor; direct
            in-process callers default to ``ActorContext.system()``. Raises AuthorizationError (403)
            when the actor may not touch the planner's domain or warehouse.
        :param hitl_mode: pause after every passing stage (``awaiting_stage_approval``) instead of
            running through to ``max_stage``.
        """
        actor = actor or ActorContext.system()
        execution_id = f"exec_{uuid.uuid4().hex[:8]}"
        project_name = (
            planner.project_name if planner else (raw_planner.get("project_name") if raw_planner else "unknown")
        )
        domain = planner.domain if planner else (raw_planner.get("domain") if raw_planner else None)

        report = ExecutionReport(
            execution_id=execution_id,
            project_name=project_name,
            domain=str(domain).lower() if domain else None,
            success=False,
            short_circuited=False,
            actor=actor.audit_trace(),
            hitl_mode=hitl_mode,
        )

        def _execute(active_dir: str) -> ExecutionReport:
            ctx = PipelineContext(
                execution_id=execution_id,
                planner=planner,
                raw_planner=raw_planner,
                workspace_dir=active_dir,
                manifest_models=manifest_models,
                report=report,
                actor=actor,
                hitl_mode=hitl_mode,
            )
            # Build Chain of Responsibility: Stage 1 -> Stage 2 (-> Stage 3)
            contract_gate = ContractGateHandler()
            graph_dbt_gate = GraphAndDbtGateHandler()
            contract_gate.set_next(graph_dbt_gate)
            if max_stage >= 3:
                graph_dbt_gate.set_next(SqlExecutionGateHandler())

            contract_gate.handle(ctx)
            return self._finalize(ctx, active_dir, first_run=True)

        return self._in_sandbox(execution_id, _execute)

    def resume(self, report: ExecutionReport, stage: int, actor: ActorContext) -> ExecutionReport:
        """Executes ``stage`` (2 or 3) of a paused HITL execution in a freshly rebuilt sandbox."""
        if stage not in (2, 3):
            raise ValueError(f"Stage {stage} cannot be resumed by the gate chain.")
        state = execution_store.get_state(report.execution_id)
        if state is None:
            raise ValueError(f"Execution '{report.execution_id}' has no resumable state.")
        planner = PlannerContract.model_validate(state.planner)

        def _execute(active_dir: str) -> ExecutionReport:
            new_root = Path(active_dir).resolve().as_posix()
            for rel_path, content in state.workspace_files.items():
                target = Path(active_dir) / rel_path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(content.replace(WORKSPACE_TOKEN, new_root), encoding="utf-8")
            ctx = PipelineContext(
                execution_id=report.execution_id,
                planner=planner,
                workspace_dir=active_dir,
                manifest_models=state.manifest_models,
                report=report,
                actor=actor,
                hitl_mode=report.hitl_mode,
            )
            self.STAGE_HANDLERS[stage]().handle(ctx)
            return self._finalize(ctx, active_dir, first_run=False)

        return self._in_sandbox(report.execution_id, _execute)

    # ------------------------------------------------------------------ internals

    def _in_sandbox(self, execution_id: str, fn: Any) -> ExecutionReport:
        if self.workspace_dir:
            result: ExecutionReport = fn(self.workspace_dir)
            return result
        with tempfile.TemporaryDirectory(prefix=f"de_agent_{execution_id}_") as temp_dir:
            result = fn(temp_dir)
            return result

    @staticmethod
    def snapshot_workspace(active_dir: str) -> dict[str, str]:
        """Text files a later stage needs to rebuild this sandbox (no dbt by-products or DuckDB files)."""
        root = Path(active_dir)
        resolved = root.resolve()
        root_forms = sorted({resolved.as_posix(), str(resolved), root.as_posix(), str(root)}, key=len, reverse=True)
        files: dict[str, str] = {}
        for path in root.rglob("*"):
            if not path.is_file():
                continue
            rel = path.relative_to(root).as_posix()
            if rel.startswith(_SNAPSHOT_EXCLUDED_PREFIXES) or rel.endswith(_SNAPSHOT_EXCLUDED_SUFFIXES):
                continue
            if "__pycache__" in path.parts:
                continue
            try:
                content = path.read_text(encoding="utf-8")
            except (UnicodeDecodeError, OSError):
                continue
            for form in root_forms:
                content = content.replace(form, WORKSPACE_TOKEN)
            files[rel] = content
        return files

    def _finalize(self, ctx: PipelineContext, active_dir: str, first_run: bool) -> ExecutionReport:
        report = ctx.report
        # Attribute each newly executed stage to the caller (who ran it, through which upstream hops).
        actor_trace = ctx.actor.audit_trace()
        for stage in report.stages:
            stage.details.setdefault("actor", actor_trace)

        if ctx.planner is not None:
            execution_store.save_state(
                report.execution_id,
                ExecutionState(
                    planner=ctx.planner.model_dump(mode="json"),
                    manifest_models=ctx.manifest_models,
                    workspace_files=self.snapshot_workspace(active_dir),
                ),
            )

        # Capture all synthesized artifacts into artifact_store before sandbox teardown
        captured = artifact_store.capture_artifacts(report.execution_id, active_dir)
        report.artifacts["captured_count"] = len(captured)
        report.artifacts["captured_files"] = [c.path for c in captured]

        sync_stage_states(report)
        if first_run:
            execution_store.save(report)
        else:
            execution_store.update(report)
        return report
