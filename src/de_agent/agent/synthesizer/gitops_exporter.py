"""Stage 4 GitOps Release Exporter (pure domain: no web framework or storage imports).

Turns a verified Stage 1-3 execution (its report as a plain dict plus its captured
workspace artifacts) into a production release bundle:

* the sandbox ``profiles.yml`` (absolute ``sandbox.duckdb`` path / mock credentials) is
  replaced by an environment-variable-driven production target for duckdb, bigquery or snowflake;
* ``PR_SUMMARY.md`` documents the execution, Medallion models, gate 1-3 evidence and the
  RBAC approval metadata;
* the bundle can be emitted as files on disk, a byte-for-byte deterministic ``.zip`` archive,
  or a simulated Git pull-request payload.
"""

from __future__ import annotations

import hashlib
import io
import re
import zipfile
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path, PurePosixPath
from typing import Any

import yaml
from pydantic import BaseModel, Field

from de_agent.agent.synthesizer.schedule_generator import (
    CronError,
    next_runs,
    parse_cron,
    resolve_timezone,
)


class GitOpsExportError(ValueError):
    """Raised when an execution is not eligible for a production release export."""


class ReleaseApproval(BaseModel):
    approved_by: str
    role: str
    timestamp: str
    email: str | None = None
    upstream_layers: list[str] = Field(default_factory=list)
    requested_by: str | None = None
    requested_role: str | None = None
    comment: str | None = None


class GitOpsPullRequest(BaseModel):
    branch_name: str
    base_branch: str
    pr_title: str
    pr_body: str
    commit_sha: str
    files_changed: list[str]


class GitOpsReleaseBundle(BaseModel):
    execution_id: str
    project_name: str
    target_warehouse: str
    profiles_source: str  # "generated_env_driven" | "admin_override"
    files: dict[str, str]
    pull_request: GitOpsPullRequest
    bundle_sha256: str

    def to_zip_bytes(self) -> bytes:
        """Deterministic archive: sorted entries, fixed timestamps and permissions."""
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            for path in sorted(self.files):
                info = zipfile.ZipInfo(filename=f"{self.project_name}/{path}", date_time=GitOpsExporter.ZIP_EPOCH)
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = 0o644 << 16
                info.create_system = 3  # unix, so external_attr is honored identically on every host
                zf.writestr(info, self.files[path].encode("utf-8"))
        return buffer.getvalue()

    def write_zip(self, zip_path: str | Path) -> Path:
        target = Path(zip_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(self.to_zip_bytes())
        return target

    def write_bundle(self, dest_dir: str | Path) -> list[Path]:
        root = Path(dest_dir)
        written: list[Path] = []
        for path in sorted(self.files):
            out = root / PurePosixPath(path)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(self.files[path], encoding="utf-8", newline="\n")
            written.append(out)
        return written

    def summary(self) -> dict[str, Any]:
        """JSON-friendly payload without the full file bodies."""
        return {
            "execution_id": self.execution_id,
            "project_name": self.project_name,
            "target_warehouse": self.target_warehouse,
            "profiles_source": self.profiles_source,
            "bundle_sha256": self.bundle_sha256,
            "file_count": len(self.files),
            "pull_request": self.pull_request.model_dump(),
        }


class GitOpsExporter:
    """Builds a production-ready GitOps release bundle from a verified Stage 3 execution."""

    SUPPORTED_WAREHOUSES = ("duckdb", "bigquery", "snowflake")
    ZIP_EPOCH = (1980, 1, 1, 0, 0, 0)
    PR_SUMMARY_PATH = "PR_SUMMARY.md"
    PROFILES_PATH = "profiles.yml"

    # Workspace paths that are runtime by-products, never release content.
    EXCLUDED_PREFIXES = ("target/", "logs/", "dbt_packages/", "release/")
    RELEASE_EXTENSIONS = (".sql", ".yml", ".yaml", ".md", ".csv")
    SCHEDULE_DAG_PREFIX = "dags/"  # Schedule-as-Code Airflow DAGs ship alongside the dbt project
    SANDBOX_SOURCE_DB = re.compile(r"""^([ \t]*)database:[ \t]*['"]?sandbox['"]?[ \t]*$""", re.MULTILINE)
    PROD_SOURCE_DB = "\\1database: \"{{ env_var('DBT_SOURCE_DATABASE', target.database) }}\""

    def __init__(self, base_branch: str = "main", branch_prefix: str = "release/de-agent"):
        self.base_branch = base_branch
        self.branch_prefix = branch_prefix.rstrip("/")

    # ------------------------------------------------------------------ public API

    def build_release(
        self,
        report: Mapping[str, Any],
        artifacts: Iterable[Mapping[str, Any]],
        approval: ReleaseApproval | Mapping[str, Any],
        target_warehouse: str | None = None,
        profiles_override: str | None = None,
    ) -> GitOpsReleaseBundle:
        """
        :param report: ``ExecutionReport.model_dump()`` of a run that passed Stages 1-3.
        :param artifacts: captured workspace artifacts, each a mapping with ``path`` and ``content``.
        :param approval: RBAC approval metadata recorded in ``PR_SUMMARY.md``.
        :param target_warehouse: production adapter; defaults to the Stage 3 target dialect.
        :param profiles_override: an admin/maintainer-edited ``profiles.yml`` to ship instead of the
            generated one. Ignored (and replaced) if it still points at the sandbox.
        """
        approval = approval if isinstance(approval, ReleaseApproval) else ReleaseApproval.model_validate(approval)
        self.assert_releasable(report)

        execution_id = str(report.get("execution_id") or "")
        project_name = str(report.get("project_name") or "dbt_project")
        gate_3 = self._gate(report, 3) or {}
        warehouse = (target_warehouse or gate_3.get("details", {}).get("target_dialect") or "duckdb").strip().lower()
        if warehouse not in self.SUPPORTED_WAREHOUSES:
            raise GitOpsExportError(
                f"Unsupported release warehouse '{warehouse}'. Supported: {', '.join(self.SUPPORTED_WAREHOUSES)}."
            )

        files: dict[str, str] = {}
        sandbox_profiles: str | None = None
        for art in artifacts:
            path = str(art.get("path", "")).replace("\\", "/").lstrip("/")
            if path == self.PROFILES_PATH:
                sandbox_profiles = str(art.get("content", ""))
                continue
            if self._is_release_file(path):
                content = self._normalize_newlines(str(art.get("content", "")))
                if path.endswith((".yml", ".yaml")):
                    # Sources pinned to the ephemeral sandbox catalog are re-pointed at the production target.
                    content = self.SANDBOX_SOURCE_DB.sub(self.PROD_SOURCE_DB, content)
                files[path] = content

        if not any(p.endswith(".sql") for p in files):
            raise GitOpsExportError(f"Execution '{execution_id}' has no synthesized SQL models to release.")

        profile_name = self._profile_name(
            profiles_override or sandbox_profiles, files.get("dbt_project.yml"), project_name
        )
        if profiles_override and not self.is_sandbox_profile(profiles_override):
            files[self.PROFILES_PATH] = self._normalize_newlines(profiles_override)
            profiles_source = "admin_override"
        else:
            files[self.PROFILES_PATH] = self.render_production_profiles(profile_name, warehouse)
            profiles_source = "generated_env_driven"

        branch_name = f"{self.branch_prefix}/{self._slug(project_name)}/{execution_id}"
        files[self.PR_SUMMARY_PATH] = self.render_pr_summary(
            report=report,
            approval=approval,
            warehouse=warehouse,
            branch_name=branch_name,
            profiles_source=profiles_source,
            release_files=sorted(files),
        )

        files = dict(sorted(files.items()))
        bundle_sha256 = self._content_digest(files, hashlib.sha256)
        commit_sha = self._content_digest(files, hashlib.sha1, salt=f"{execution_id}:{self.base_branch}")

        pull_request = GitOpsPullRequest(
            branch_name=branch_name,
            base_branch=self.base_branch,
            pr_title=f"[de-agent] Promote {project_name} ({execution_id}) to production ({warehouse})",
            pr_body=files[self.PR_SUMMARY_PATH],
            commit_sha=commit_sha,
            files_changed=list(files),
        )

        return GitOpsReleaseBundle(
            execution_id=execution_id,
            project_name=project_name,
            target_warehouse=warehouse,
            profiles_source=profiles_source,
            files=files,
            pull_request=pull_request,
            bundle_sha256=bundle_sha256,
        )

    @classmethod
    def assert_releasable(cls, report: Mapping[str, Any]) -> None:
        """Raises GitOpsExportError unless Stages 1, 2 and 3 all passed."""
        missing = [n for n in (1, 2, 3) if not (cls._gate(report, n) or {}).get("success")]
        if missing or not report.get("success") or report.get("short_circuited"):
            stages = ", ".join(f"Stage {n}" for n in missing) or "overall run"
            raise GitOpsExportError(
                f"Execution '{report.get('execution_id')}' is not releasable: {stages} did not pass."
            )

    @staticmethod
    def is_sandbox_profile(content: str) -> bool:
        """True when a profiles.yml still targets the ephemeral sandbox or embeds mock credentials."""
        if re.search(r"sandbox\.duckdb|mock_(account|user|password|role|wh)", content or ""):
            return True
        try:
            parsed = yaml.safe_load(content) or {}
        except yaml.YAMLError:
            return True
        for profile in parsed.values() if isinstance(parsed, dict) else []:
            outputs = profile.get("outputs", {}) if isinstance(profile, dict) else {}
            for output in outputs.values() if isinstance(outputs, dict) else []:
                if not isinstance(output, dict):
                    continue
                path = str(output.get("path", ""))
                if output.get("type") == "duckdb" and (
                    path == ":memory:" or (Path(path).is_absolute() and "env_var" not in path)
                ):
                    return True
        return False

    @staticmethod
    def render_production_profiles(profile_name: str, warehouse: str) -> str:
        """Environment-variable-driven production target. Secrets use dbt's DBT_ENV_SECRET_ prefix."""
        threads = "{{ env_var('DBT_THREADS', '4') | int }}"
        if warehouse == "bigquery":
            output: dict[str, Any] = {
                "type": "bigquery",
                "method": "service-account",
                "keyfile": "{{ env_var('DBT_BIGQUERY_KEYFILE') }}",
                "project": "{{ env_var('DBT_BIGQUERY_PROJECT') }}",
                "dataset": "{{ env_var('DBT_BIGQUERY_DATASET', 'analytics') }}",
                "location": "{{ env_var('DBT_BIGQUERY_LOCATION', 'US') }}",
                "threads": threads,
                "job_execution_timeout_seconds": 600,
                "job_retries": 1,
            }
        elif warehouse == "snowflake":
            output = {
                "type": "snowflake",
                "account": "{{ env_var('DBT_SNOWFLAKE_ACCOUNT') }}",
                "user": "{{ env_var('DBT_SNOWFLAKE_USER') }}",
                "private_key": "{{ env_var('DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY') }}",
                "private_key_passphrase": "{{ env_var('DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE', '') }}",
                "role": "{{ env_var('DBT_SNOWFLAKE_ROLE') }}",
                "database": "{{ env_var('DBT_SNOWFLAKE_DATABASE') }}",
                "warehouse": "{{ env_var('DBT_SNOWFLAKE_WAREHOUSE') }}",
                "schema": "{{ env_var('DBT_SNOWFLAKE_SCHEMA', 'analytics') }}",
                "threads": threads,
                "client_session_keep_alive": False,
            }
        else:
            output = {
                "type": "duckdb",
                "path": "{{ env_var('DBT_DUCKDB_PATH', 'warehouse.duckdb') }}",
                "threads": threads,
            }

        document = {profile_name: {"target": "prod", "outputs": {"prod": output}}}
        header = (
            "# Production dbt profile generated by de-agent Stage 4 GitOps exporter.\n"
            "# All connection settings are resolved from environment variables at runtime;\n"
            "# no credentials or sandbox paths are committed.\n"
        )
        return header + yaml.safe_dump(document, sort_keys=False, default_flow_style=False)

    def render_pr_summary(
        self,
        report: Mapping[str, Any],
        approval: ReleaseApproval,
        warehouse: str,
        branch_name: str,
        profiles_source: str,
        release_files: list[str],
    ) -> str:
        execution_id = report.get("execution_id")
        project_name = report.get("project_name")
        g1 = (self._gate(report, 1) or {}).get("details", {})
        g2 = (self._gate(report, 2) or {}).get("details", {})
        g3 = (self._gate(report, 3) or {}).get("details", {})

        lines: list[str] = [
            f"# Production Release: `{project_name}`",
            "",
            "| Field | Value |",
            "|---|---|",
            f"| Execution ID | `{execution_id}` |",
            f"| Target warehouse | `{warehouse}` |",
            f"| Release branch | `{branch_name}` -> `{self.base_branch}` |",
            f"| profiles.yml | {profiles_source} |",
            "",
            "## Medallion Models",
            "",
        ]

        layered = self._models_by_layer(g3.get("generated_sql_files", []))
        if layered:
            lines += ["| Layer | Models |", "|---|---|"]
            lines += [f"| {layer} | {', '.join(f'`{m}`' for m in models)} |" for layer, models in layered.items()]
        else:
            lines.append("_No models recorded._")
        order = g2.get("topological_order") or []
        if order:
            lines += ["", f"Build order: {' -> '.join(f'`{m}`' for m in order)}"]

        pii = g1.get("pii_governance") or []
        lines += [
            "",
            "## Gate 1: Contract & PII Audit",
            "",
            f"- Models: {g1.get('models_count', 0)}, sources: {g1.get('sources_count', 0)}",
            f"- PII columns detected: {g1.get('pii_columns_detected', len(pii))}",
        ]
        if pii:
            lines += ["", "| Model | Column | PII type |", "|---|---|---|"]
            lines += [f"| `{p.get('model')}` | `{p.get('column')}` | {p.get('pii_type')} |" for p in pii]

        blast = g2.get("blast_radius") or {}
        changes = blast.get("changes") or []
        if blast.get("is_breaking") and blast.get("is_permitted_with_v2"):
            blast_status = "BREAKING (permitted via _v2 versioning)"
        elif blast.get("is_breaking"):
            blast_status = "BREAKING"
        else:
            blast_status = "NON-BREAKING"
        lines += [
            "",
            "## Gate 2: Blast Radius",
            "",
            f"- Status: **{blast_status}**",
            f"- Schema changes: {len(changes)}",
            f"- Self-healing attempts: {g2.get('healing_attempts', 0)}",
        ]
        lines += [f"  - `{c.get('model_name')}` {c.get('change_type')}: {c.get('description')}" for c in changes]

        ut = g3.get("unit_tests") or {}
        lines += [
            "",
            "## Gate 3: SQL Linter & dbt Unit Tests",
            "",
            f"- Dialect: `{g3.get('target_dialect', warehouse)}`",
            f"- Lint: {'PASSED' if g3.get('lint_passed') else 'FAILED'} "
            f"({g3.get('lint_models_checked', 0)} models, {len(g3.get('lint_violations') or [])} violations)",
            f"- Compile: {self._fmt_bool(g3.get('compile_success'))}",
            f"- Unit tests: {ut.get('passed', 0)}/{ut.get('total', 0)} passed, "
            f"{ut.get('failed', 0)} failed, {ut.get('error', 0)} errored, {ut.get('skipped', 0)} skipped",
            "",
            "## RBAC Approval",
            "",
            f"- approved_by: `{approval.approved_by}`" + (f" ({approval.email})" if approval.email else ""),
            f"- role: `{approval.role}`",
            f"- timestamp: `{approval.timestamp}`",
        ]
        if approval.requested_by:
            lines.append(f"- requested_by: `{approval.requested_by}` ({approval.requested_role or 'unknown role'})")
        if approval.upstream_layers:
            lines.append(f"- upstream chain: {' -> '.join(approval.upstream_layers)}")
        if approval.comment:
            lines.append(f"- comment: {approval.comment}")

        lines += self._hitl_audit_table(report)
        lines += self._schedule_table(report)
        lines += ["", "## Files", ""] + [f"- `{f}`" for f in [*release_files, self.PR_SUMMARY_PATH]]
        return "\n".join(lines) + "\n"

    @staticmethod
    def _cell(value: Any) -> str:
        """Markdown-table-safe cell text."""
        text = " ".join(str(value).split()) if value not in (None, "") else "-"
        return text.replace("|", "\\|")

    def _hitl_audit_table(self, report: Mapping[str, Any]) -> list[str]:
        records = report.get("stage_approvals") or []
        lines = ["", "## HITL Approval Audit Trail", ""]
        if not records:
            return [*lines, "_No per-stage human approvals were recorded (pipeline ran without HITL gates)._"]
        lines += [
            "| Stage | Decision | Actor | Role | Upstream Chain | Note | Timestamp |",
            "|---|---|---|---|---|---|---|",
        ]
        for r in records:
            chain = " -> ".join(r.get("upstream_chain") or [])
            lines.append(
                f"| {r.get('stage')}. {self._cell(r.get('stage_name'))} | **{r.get('decision')}** "
                f"| `{self._cell(r.get('actor_id'))}` | {self._cell(r.get('actor_role'))} | {self._cell(chain)} "
                f"| {self._cell(r.get('note'))} | `{self._cell(r.get('timestamp'))}` |"
            )
        return lines

    def _schedule_table(self, report: Mapping[str, Any]) -> list[str]:
        previews = [p for p in report.get("schedule_previews") or [] if p.get("valid")]
        lines = ["", "## Scheduled Orchestration", ""]
        if not previews:
            return [*lines, "_No schedules declared in planner.json._"]
        lines += [
            "| Name | Orchestrator | Cron & Timezone | Selector | Retries | Max Active Runs | Next 3 Runs |",
            "|---|---|---|---|---|---|---|",
        ]
        for p in previews:
            upcoming = p.get("next_runs") or []
            try:
                # Recomputed at release time so the table is current, not as of Stage 1.
                cron = parse_cron(str(p.get("cron")))
                zone, _ = resolve_timezone(str(p.get("timezone") or "UTC"))
                upcoming = [d.isoformat() for d in next_runs(cron, zone, count=3)]
            except CronError:
                pass  # keep the Stage 1 preview
            status = "" if p.get("enabled", True) else " (disabled)"
            lines.append(
                f"| `{self._cell(p.get('name'))}`{status} | {self._cell(p.get('orchestrator'))} "
                f"| `{self._cell(p.get('cron'))}` {self._cell(p.get('timezone'))} "
                f"| {self._cell(p.get('dbt_selector') or 'full medallion build')} | {p.get('retries', 0)} "
                f"| {p.get('max_active_runs', 1)} | {'<br>'.join(upcoming[:3]) or '-'} |"
            )
        return lines

    # ------------------------------------------------------------------ helpers

    @staticmethod
    def _gate(report: Mapping[str, Any], number: int) -> dict[str, Any] | None:
        if number == 3 and report.get("gate_3"):
            return report["gate_3"]
        prefix = f"Stage {number}:"
        for stage in report.get("stages") or []:
            if str(stage.get("stage_name", "")).startswith(prefix):
                return stage
        return None

    def _is_release_file(self, path: str) -> bool:
        if not path or path.startswith(self.EXCLUDED_PREFIXES) or path in {self.PR_SUMMARY_PATH}:
            return False
        if path.startswith(self.SCHEDULE_DAG_PREFIX) and path.endswith(".py"):
            return True
        return path.endswith(self.RELEASE_EXTENSIONS)

    @staticmethod
    def _profile_name(profiles: str | None, dbt_project: str | None, fallback: str) -> str:
        for doc, key in ((dbt_project, "profile"), (profiles, None)):
            if not doc:
                continue
            try:
                parsed = yaml.safe_load(doc)
            except yaml.YAMLError:
                continue
            if not isinstance(parsed, dict):
                continue
            if key and parsed.get(key):
                return str(parsed[key])
            if key is None:
                names = [k for k in parsed if k != "config"]
                if names:
                    return str(names[0])
        return fallback

    @staticmethod
    def _models_by_layer(sql_files: list[str]) -> dict[str, list[str]]:
        layered: dict[str, list[str]] = {}
        for f in sql_files:
            parts = PurePosixPath(f).parts
            layer = parts[1] if len(parts) >= 3 and parts[0] == "models" else "models"
            layered.setdefault(layer, []).append(PurePosixPath(f).stem)
        return layered

    @staticmethod
    def _content_digest(files: Mapping[str, str], algo: Callable[[], hashlib._Hash], salt: str = "") -> str:
        h = algo()
        h.update(salt.encode("utf-8"))
        for path in sorted(files):
            h.update(path.encode("utf-8") + b"\0" + files[path].encode("utf-8") + b"\0")
        return h.hexdigest()

    @staticmethod
    def _normalize_newlines(text: str) -> str:
        return text.replace("\r\n", "\n")

    @staticmethod
    def _slug(value: str) -> str:
        return re.sub(r"[^a-z0-9_-]+", "-", value.lower()).strip("-") or "project"

    @staticmethod
    def _fmt_bool(value: Any) -> str:
        if value is None:
            return "SKIPPED (non-DuckDB target)"
        return "PASSED" if value else "FAILED"


__all__ = [
    "GitOpsExportError",
    "GitOpsExporter",
    "GitOpsPullRequest",
    "GitOpsReleaseBundle",
    "ReleaseApproval",
]
