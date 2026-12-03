from __future__ import annotations
import json
import os
import re
import shutil
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
import duckdb
from pydantic import BaseModel


class DbtCommandResult(BaseModel):
    command: str
    exit_code: int
    stdout: str
    stderr: str
    success: bool
    error_summary: Optional[str] = None


class DbtAdapter:
    """GoF Adapter pattern decoupling the Agent and Pipeline from dbt CLI subprocess invocation."""

    ANSI_ESCAPE = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")

    def __init__(self, project_dir: str | Path, profiles_dir: Optional[str | Path] = None):
        self.project_dir = Path(project_dir).resolve()
        self.profiles_dir = Path(profiles_dir or project_dir).resolve()

    def _strip_ansi(self, text: str) -> str:
        return self.ANSI_ESCAPE.sub("", text)

    def run_command(self, args: List[str], timeout_seconds: int = 60) -> DbtCommandResult:
        """Executes a dbt CLI command with project and profiles directory flags."""
        dbt_exe = shutil.which("dbt") or "dbt"
        cmd = [
            dbt_exe,
            "--no-use-colors",
            *args,
            "--project-dir",
            str(self.project_dir),
            "--profiles-dir",
            str(self.profiles_dir),
        ]

        env = os.environ.copy()
        env["DBT_PROFILES_DIR"] = str(self.profiles_dir).replace("\\", "/")

        try:
            import subprocess
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout_seconds,
                check=False,
                env=env,
            )
            stdout = self._strip_ansi(proc.stdout or "")
            stderr = self._strip_ansi(proc.stderr or "")
            exit_code = proc.returncode
            success = exit_code == 0

            error_summary = None
            if not success:
                error_summary = stderr.strip() or stdout.strip()

            return DbtCommandResult(
                command=" ".join(cmd),
                exit_code=exit_code,
                stdout=stdout,
                stderr=stderr,
                success=success,
                error_summary=error_summary,
            )
        except Exception as ex:
            return DbtCommandResult(
                command=" ".join(cmd),
                exit_code=1,
                stdout="",
                stderr=str(ex),
                success=False,
                error_summary=str(ex),
            )

    def parse(self) -> DbtCommandResult:
        """Runs `dbt parse` to validate all YAML models, schemas, and unit tests."""
        return self.run_command(["parse"])

    def compile(self) -> DbtCommandResult:
        """Runs `dbt compile` to render Jinja/ref/source macros into executable SQL."""
        return self.run_command(["compile"])

    def debug(self) -> DbtCommandResult:
        """Runs `dbt debug` to validate adapter connectivity and warehouse profile."""
        return self.run_command(["debug"])

    def run_unit_tests(self) -> DbtCommandResult:
        """Executes dbt 1.8+ unit tests (`dbt test --select test_type:unit`) inside the sandbox."""
        return self.run_command(["test", "--select", "test_type:unit"])

    @staticmethod
    def _quote_ident(identifier: str) -> str:
        return '"' + identifier.replace('"', '""') + '"'

    @staticmethod
    def _map_to_duckdb_type(col_type: Optional[str]) -> str:
        raw = (col_type or "").strip().lower()
        if not raw:
            return "VARCHAR"
        if any(tok in raw for tok in ("int64", "bigint", "long")):
            return "BIGINT"
        if any(tok in raw for tok in ("smallint", "tinyint", "int32", "integer", "int")):
            return "INTEGER"
        if any(tok in raw for tok in ("float64", "float", "double", "real")):
            return "DOUBLE"
        if any(tok in raw for tok in ("decimal", "numeric", "number")):
            return "DOUBLE"
        if "bool" in raw:
            return "BOOLEAN"
        if raw == "date":
            return "DATE"
        if "timestamp" in raw or "datetime" in raw:
            return "TIMESTAMP"
        return "VARCHAR"

    @staticmethod
    def _infer_duckdb_type_from_value(val: Any) -> str:
        if isinstance(val, bool):
            return "BOOLEAN"
        if isinstance(val, int):
            return "BIGINT"
        if isinstance(val, float):
            return "DOUBLE"
        return "VARCHAR"

    def seed_sandbox_schemas(
        self,
        db_filename: str = "sandbox.duckdb",
        manifest_path: Optional[str | Path] = None,
        planner: Any = None,
    ) -> Dict[str, Any]:
        """
        Pre-creates empty schema/table shells in sandbox.duckdb from parsed dbt manifest
        metadata so `dbt test --select test_type:unit` can introspect columns cleanly.
        """
        resolved_manifest = (
            Path(manifest_path) if manifest_path else self.project_dir / "target" / "manifest.json"
        )
        if not resolved_manifest.exists():
            return {"seeded_tables": 0, "tables": []}

        manifest = json.loads(resolved_manifest.read_text(encoding="utf-8"))
        table_specs: Dict[Tuple[str, str], Dict[str, str]] = {}
        source_lookup: Dict[Tuple[str, str], Tuple[str, str]] = {}
        model_lookup: Dict[str, Tuple[str, str]] = {}

        for src in manifest.get("sources", {}).values():
            schema_name = src.get("schema") or src.get("source_name") or "main"
            table_name = src.get("identifier") or src.get("name")
            if not table_name:
                continue
            key = (schema_name, table_name)
            source_lookup[(src.get("source_name", ""), src.get("name", ""))] = key
            cols = table_specs.setdefault(key, {})
            for col_name, col_meta in (src.get("columns") or {}).items():
                cols[col_name] = self._map_to_duckdb_type((col_meta or {}).get("data_type"))

        for node in manifest.get("nodes", {}).values():
            if node.get("resource_type") != "model":
                continue
            schema_name = node.get("schema") or "main"
            table_name = node.get("alias") or node.get("name")
            if not table_name:
                continue
            key = (schema_name, table_name)
            model_lookup[node.get("name", table_name)] = key
            cols = table_specs.setdefault(key, {})
            for col_name, col_meta in (node.get("columns") or {}).items():
                cols[col_name] = self._map_to_duckdb_type((col_meta or {}).get("data_type"))

        # Augment column metadata directly from PlannerContract if present
        if planner is not None:
            for src in getattr(planner, "sources", []):
                for tbl in getattr(src, "tables", []):
                    key = source_lookup.get(
                        (src.name, tbl.name),
                        (src.schema_name or src.name, tbl.name),
                    )
                    cols = table_specs.setdefault(key, {})
                    for col in getattr(tbl, "columns", []):
                        cols.setdefault(col.name, self._map_to_duckdb_type(getattr(col, "data_type", None)))
            for model in getattr(planner, "models", []):
                key = model_lookup.get(model.name)
                if key:
                    cols = table_specs.setdefault(key, {})
                    for col in getattr(model, "columns", []):
                        cols.setdefault(col.name, self._map_to_duckdb_type(getattr(col, "data_type", None)))

        # Infer any extra fixture-only columns from unit_tests[*].given[*].rows
        source_pat = re.compile(r"source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)")
        ref_pat = re.compile(r"ref\(\s*['\"]([^'\"]+)['\"]\s*\)")
        for ut in manifest.get("unit_tests", {}).values():
            for given_item in ut.get("given") or []:
                inp = str(given_item.get("input", ""))
                target_key: Optional[Tuple[str, str]] = None
                src_m = source_pat.search(inp)
                ref_m = ref_pat.search(inp)
                if src_m:
                    target_key = source_lookup.get((src_m.group(1), src_m.group(2)))
                elif ref_m:
                    target_key = model_lookup.get(ref_m.group(1))
                if not target_key:
                    continue
                cols = table_specs.setdefault(target_key, {})
                for row in given_item.get("rows") or []:
                    if isinstance(row, dict):
                        for col_name, col_val in row.items():
                            cols.setdefault(col_name, self._infer_duckdb_type_from_value(col_val))

        db_path = (self.project_dir / db_filename).resolve()
        seeded: List[Dict[str, str]] = []
        conn = None
        try:
            conn = duckdb.connect(str(db_path))
            for (schema_name, table_name), cols in table_specs.items():
                effective_cols = cols if cols else {"_placeholder_col": "VARCHAR"}
                conn.execute(f"CREATE SCHEMA IF NOT EXISTS {self._quote_ident(schema_name)}")
                cols_ddl = ", ".join(
                    f"{self._quote_ident(col_name)} {col_type}"
                    for col_name, col_type in effective_cols.items()
                )
                conn.execute(
                    f"CREATE OR REPLACE TABLE {self._quote_ident(schema_name)}.{self._quote_ident(table_name)} ({cols_ddl})"
                )
                seeded.append({"schema": schema_name, "table": table_name})
        finally:
            if conn is not None:
                conn.close()

        return {"seeded_tables": len(seeded), "tables": seeded}

    def parse_unit_test_results(self) -> Dict[str, Any]:
        """Parses `target/run_results.json` and `target/manifest.json` for unit test outcomes."""
        run_results_path = self.project_dir / "target" / "run_results.json"
        manifest_path = self.project_dir / "target" / "manifest.json"
        ut_meta: Dict[str, Dict[str, Any]] = {}
        if manifest_path.exists():
            try:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                for uid, meta in (manifest.get("unit_tests") or {}).items():
                    ut_meta[uid] = {
                        "name": meta.get("name", uid.split(".")[-1]),
                        "model": meta.get("model", ""),
                    }
            except Exception:
                ut_meta = {}

        if not run_results_path.exists():
            return {
                "total": 0,
                "passed": 0,
                "failed": 0,
                "error": 0,
                "skipped": 0,
                "results": [],
            }

        data = json.loads(run_results_path.read_text(encoding="utf-8"))
        entries: List[Dict[str, Any]] = []
        passed = failed = error = skipped = 0

        for item in data.get("results", []):
            uid = str(item.get("unique_id", ""))
            if not uid.startswith("unit_test."):
                continue
            status = str(item.get("status", "unknown")).lower()
            if status == "pass":
                passed += 1
            elif status == "fail":
                failed += 1
            elif status == "error":
                error += 1
            elif status == "skipped":
                skipped += 1

            meta = ut_meta.get(uid, {})
            entries.append({
                "unique_id": uid,
                "name": meta.get("name") or uid.split(".")[-1],
                "model": meta.get("model", ""),
                "status": status,
                "execution_time": round(float(item.get("execution_time", 0.0) or 0.0), 4),
                "message": item.get("message") or "",
            })

        return {
            "total": len(entries),
            "passed": passed,
            "failed": failed,
            "error": error,
            "skipped": skipped,
            "results": entries,
        }

    @classmethod
    def inspect_sandbox_db(cls, db_path: str | Path) -> Dict[str, Any]:
        """Opens a temporary DuckDB inspection connection and guarantees close() before sandbox teardown."""
        resolved_path = Path(db_path).resolve()
        conn = None
        try:
            conn = duckdb.connect(str(resolved_path))
            catalog_row = conn.execute("SELECT current_database()").fetchone()
            table_rows = conn.execute(
                "SELECT table_schema, table_name FROM information_schema.tables"
            ).fetchall()
            return {
                "db_path": resolved_path.as_posix(),
                "catalog": catalog_row[0] if catalog_row else resolved_path.stem,
                "tables": [{"schema": row[0], "name": row[1]} for row in table_rows],
            }
        finally:
            if conn is not None:
                conn.close()

    def inspect_duckdb(self, db_filename: str = "sandbox.duckdb") -> Dict[str, Any]:
        """Inspects the file-backed DuckDB catalog inside the active sandbox directory."""
        return self.inspect_sandbox_db(self.project_dir / db_filename)

    @classmethod
    def verify_runtime(cls, warehouse: str = "duckdb", project_name: str = "runtime_verify") -> DbtCommandResult:
        """Validates adapter connectivity inside an ephemeral OS temp directory destroyed cleanly on exit."""
        with tempfile.TemporaryDirectory(prefix="de_agent_runtime_verify_") as tmp_dir:
            tmp_path = Path(tmp_dir)
            sandbox_db_path = (tmp_path / "sandbox.duckdb").as_posix()

            # Scaffold minimal project and file-backed sandbox profile
            (tmp_path / "dbt_project.yml").write_text(
                f"name: '{project_name}'\nversion: '1.0.0'\nconfig-version: 2\nprofile: '{project_name}'\n",
                encoding="utf-8",
            )

            if warehouse == "duckdb":
                profile_body = (
                    f"{project_name}:\n"
                    f"  target: dev\n"
                    f"  outputs:\n"
                    f"    dev:\n"
                    f"      type: duckdb\n"
                    f"      path: \"{sandbox_db_path}\"\n"
                )
            elif warehouse == "bigquery":
                profile_body = (
                    f"{project_name}:\n"
                    f"  target: dev\n"
                    f"  outputs:\n"
                    f"    dev:\n"
                    f"      type: bigquery\n"
                    f"      method: oauth\n"
                    f"      project: '{project_name}'\n"
                    f"      dataset: 'analytics'\n"
                )
            elif warehouse == "snowflake":
                profile_body = (
                    f"{project_name}:\n"
                    f"  target: dev\n"
                    f"  outputs:\n"
                    f"    dev:\n"
                    f"      type: snowflake\n"
                    f"      account: 'test'\n"
                    f"      user: 'test'\n"
                    f"      password: 'test'\n"
                    f"      role: 'test'\n"
                    f"      database: 'test'\n"
                    f"      warehouse: 'test'\n"
                    f"      schema: 'public'\n"
                )
            else:
                profile_body = (
                    f"{project_name}:\n"
                    f"  target: dev\n"
                    f"  outputs:\n"
                    f"    dev:\n"
                    f"      type: {warehouse}\n"
                    f"      path: \"{sandbox_db_path}\"\n"
                )

            (tmp_path / "profiles.yml").write_text(profile_body, encoding="utf-8")
            (tmp_path / "models").mkdir(parents=True, exist_ok=True)

            adapter = cls(project_dir=tmp_path, profiles_dir=tmp_path)
            res = adapter.debug()

            if res.success and warehouse == "duckdb":
                # Verify DuckDB file lock is cleanly released before TemporaryDirectory cleanup
                cls.inspect_sandbox_db(tmp_path / "sandbox.duckdb")

            return res
