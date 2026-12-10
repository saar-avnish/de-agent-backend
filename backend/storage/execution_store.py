from __future__ import annotations
import json
import os
import sqlite3
import threading
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field
from backend.contracts.result_schema import ExecutionReport, current_utc_iso


class RuntimeConfig(BaseModel):
    project_name: str = Field(default="enterprise_dw")
    warehouse: str = Field(default="duckdb")
    dialect_path: str = Field(default=":memory:")
    artifact_backend: str = Field(default="memory")
    status: str = Field(default="INITIALIZED")
    message: str = Field(default="Runtime initialized with in-memory DuckDB sandbox.")


class ExecutionStore:
    """Thread-safe backend in-memory server state store for pipeline execution reports and runtime state."""

    def __init__(self):
        self._lock = threading.Lock()
        self._executions: Dict[str, ExecutionReport] = {}
        self._execution_order: List[str] = []
        self._runtime_config = RuntimeConfig()

    def save(self, report: ExecutionReport) -> ExecutionReport:
        with self._lock:
            self._executions[report.execution_id] = report
            if report.execution_id in self._execution_order:
                self._execution_order.remove(report.execution_id)
            self._execution_order.append(report.execution_id)
            return report

    def update(self, report: ExecutionReport) -> ExecutionReport:
        """Replaces a stored report in place without changing which execution is 'latest'."""
        with self._lock:
            if report.execution_id not in self._executions:
                self._execution_order.append(report.execution_id)
            self._executions[report.execution_id] = report
            return report

    def get_latest(self) -> Optional[ExecutionReport]:
        with self._lock:
            if not self._execution_order:
                return None
            latest_id = self._execution_order[-1]
            return self._executions.get(latest_id)

    def get(self, execution_id: str) -> Optional[ExecutionReport]:
        with self._lock:
            return self._executions.get(execution_id)

    def list_all(self) -> List[ExecutionReport]:
        with self._lock:
            return [self._executions[eid] for eid in reversed(self._execution_order)]

    def set_runtime_config(self, config: RuntimeConfig) -> RuntimeConfig:
        with self._lock:
            self._runtime_config = config
            return self._runtime_config

    def get_runtime_config(self) -> RuntimeConfig:
        with self._lock:
            return self._runtime_config

    def clear(self) -> None:
        with self._lock:
            self._executions.clear()
            self._execution_order.clear()


class AuditRecord(BaseModel):
    id: int
    execution_id: str
    action: str  # PROMOTION_REQUESTED | PRODUCTION_APPROVED | PROMOTED | REJECTED | PROFILES_UPDATED
    actor_id: str
    actor_email: Optional[str] = None
    actor_role: str
    upstream_layers: List[str] = Field(default_factory=list)
    promotion_status: str
    timestamp: str
    details: Dict[str, Any] = Field(default_factory=dict)


class Stage4AuditLog:
    """
    Append-only SQLite audit trail for Stage 4 promotion requests and admin approvals.

    Persists to ``STAGE4_AUDIT_DB_PATH`` when set; otherwise uses an in-memory database so that
    tests and ephemeral deployments leave zero files on the host disk.
    """

    _SCHEMA = """
        CREATE TABLE IF NOT EXISTS stage4_audit (
            id               INTEGER PRIMARY KEY AUTOINCREMENT,
            execution_id     TEXT NOT NULL,
            action           TEXT NOT NULL,
            actor_id         TEXT NOT NULL,
            actor_email      TEXT,
            actor_role       TEXT NOT NULL,
            upstream_layers  TEXT NOT NULL DEFAULT '[]',
            promotion_status TEXT NOT NULL,
            timestamp        TEXT NOT NULL,
            details          TEXT NOT NULL DEFAULT '{}'
        );
        CREATE INDEX IF NOT EXISTS ix_stage4_audit_exec ON stage4_audit (execution_id);
    """

    def __init__(self, db_path: Optional[str] = None):
        self.db_path = db_path or os.environ.get("STAGE4_AUDIT_DB_PATH") or ":memory:"
        self._lock = threading.Lock()
        if self.db_path != ":memory:":
            parent = os.path.dirname(os.path.abspath(self.db_path))
            os.makedirs(parent, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock, self._conn:
            self._conn.executescript(self._SCHEMA)

    @property
    def is_persistent(self) -> bool:
        return self.db_path != ":memory:"

    def record(
        self,
        execution_id: str,
        action: str,
        actor: Dict[str, Any],
        promotion_status: str,
        details: Optional[Dict[str, Any]] = None,
    ) -> AuditRecord:
        timestamp = current_utc_iso()
        row = (
            execution_id,
            action,
            str(actor.get("user_id") or "anonymous"),
            actor.get("email"),
            str(actor.get("role") or "unknown"),
            json.dumps(list(actor.get("upstream_layers") or [])),
            promotion_status,
            timestamp,
            json.dumps(details or {}, default=str, sort_keys=True),
        )
        with self._lock, self._conn:
            cur = self._conn.execute(
                "INSERT INTO stage4_audit (execution_id, action, actor_id, actor_email, actor_role, "
                "upstream_layers, promotion_status, timestamp, details) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
            record_id = cur.lastrowid
        return AuditRecord(
            id=record_id,
            execution_id=execution_id,
            action=action,
            actor_id=row[2],
            actor_email=row[3],
            actor_role=row[4],
            upstream_layers=json.loads(row[5]),
            promotion_status=promotion_status,
            timestamp=timestamp,
            details=details or {},
        )

    def list(self, execution_id: Optional[str] = None) -> List[AuditRecord]:
        query = "SELECT * FROM stage4_audit"
        params: tuple = ()
        if execution_id:
            query += " WHERE execution_id = ?"
            params = (execution_id,)
        query += " ORDER BY id ASC"
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
        return [
            AuditRecord(
                id=r["id"],
                execution_id=r["execution_id"],
                action=r["action"],
                actor_id=r["actor_id"],
                actor_email=r["actor_email"],
                actor_role=r["actor_role"],
                upstream_layers=json.loads(r["upstream_layers"]),
                promotion_status=r["promotion_status"],
                timestamp=r["timestamp"],
                details=json.loads(r["details"]),
            )
            for r in rows
        ]

    def clear(self) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM stage4_audit")

    def close(self) -> None:
        with self._lock:
            self._conn.close()


execution_store = ExecutionStore()
stage4_audit_log = Stage4AuditLog()
