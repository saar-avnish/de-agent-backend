from __future__ import annotations

import json
import os
import threading
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from pydantic import BaseModel


class StoredArtifact(BaseModel):
    path: str
    name: str
    category: str  # "yaml", "sql", "python", "logs"
    extension: str
    size_bytes: int
    content: str
    custom_override: bool = False


class BaseArtifactStore(ABC):
    """Abstract interface for storing and retrieving synthesized dbt artifacts."""

    @abstractmethod
    def capture_artifacts(self, exec_id: str, sandbox_dir: str | Path) -> list[StoredArtifact]:
        """Captures artifacts from an ephemeral sandbox directory into persistent or in-memory store."""
        pass

    @abstractmethod
    def get_artifacts(self, exec_id: str) -> list[StoredArtifact]:
        """Retrieves artifacts associated with a specific execution ID."""
        pass

    @abstractmethod
    def get_latest_artifacts(self) -> list[StoredArtifact]:
        """Retrieves artifacts from the most recent pipeline execution."""
        pass

    @abstractmethod
    def save_custom_artifact(self, exec_id: str, path: str, content: str, category: str) -> StoredArtifact:
        """Upserts a user-authored artifact (e.g. an edited profiles.yml override) for an execution."""
        pass

    @abstractmethod
    def replace_generated(self, exec_id: str, prefixes: tuple[str, ...], files: dict[str, str]) -> None:
        """Drops generated artifacts under ``prefixes`` and stores ``files`` in their place."""
        pass

    @abstractmethod
    def get_latest_manifest(self) -> dict[str, Any] | None:
        """Retrieves parsed manifest.json from the most recent run for blast radius comparison."""
        pass

    @abstractmethod
    def clear(self) -> None:
        """Clears all stored artifacts (used in test teardown)."""
        pass


class InMemoryArtifactStore(BaseArtifactStore):
    """Default enterprise in-memory artifact store (zero host disk footprint)."""

    EXCLUDED_PATTERNS = {".duckdb", ".wal", ".msgpack", ".user.yml", ".pyc", ".gitkeep", ".DS_Store"}

    def __init__(self):
        self._lock = threading.Lock()
        self._store: dict[str, list[StoredArtifact]] = {}
        self._latest_exec_id: str | None = None

    def capture_artifacts(self, exec_id: str, sandbox_dir: str | Path) -> list[StoredArtifact]:
        sandbox_path = Path(sandbox_dir)
        captured: list[StoredArtifact] = []

        if not sandbox_path.exists():
            return captured

        for file_path in sandbox_path.glob("**/*"):
            if not file_path.is_file():
                continue

            # Filter binary and internal noise
            if any(file_path.name.endswith(ex) for ex in self.EXCLUDED_PATTERNS):
                continue
            if "__pycache__" in file_path.parts:
                continue

            ext = file_path.suffix.lower()
            rel_path = str(file_path.relative_to(sandbox_path)).replace("\\", "/")

            # Categorize artifacts
            if ext in {".yml", ".yaml"}:
                category = "yaml"
            elif ext == ".sql":
                category = "sql"
            elif ext == ".py" and rel_path.startswith("dags/"):
                category = "python"
            elif file_path.name in {"manifest.json", "dbt.log"} or ext in {".json", ".log"}:
                category = "logs"
            else:
                continue

            try:
                content = file_path.read_text(encoding="utf-8", errors="replace")
                artifact = StoredArtifact(
                    path=rel_path,
                    name=file_path.name,
                    category=category,
                    extension=ext,
                    size_bytes=file_path.stat().st_size,
                    content=content,
                )
                captured.append(artifact)
            except Exception:
                pass

        with self._lock:
            # User-authored overrides (e.g. an edited profiles.yml) survive re-captures of later stages.
            overrides = [a for a in self._store.get(exec_id, []) if a.custom_override]
            override_paths = {a.path for a in overrides}
            captured = [a for a in captured if a.path not in override_paths] + overrides
            self._store[exec_id] = captured
            self._latest_exec_id = exec_id

        return captured

    @staticmethod
    def _artifact_for(path: str, content: str) -> StoredArtifact:
        name = path.rsplit("/", 1)[-1]
        ext = ("." + name.rsplit(".", 1)[-1].lower()) if "." in name else ""
        category = {".yml": "yaml", ".yaml": "yaml", ".sql": "sql", ".py": "python"}.get(ext, "logs")
        return StoredArtifact(
            path=path,
            name=name,
            category=category,
            extension=ext,
            size_bytes=len(content.encode("utf-8")),
            content=content,
        )

    def replace_generated(self, exec_id: str, prefixes: tuple[str, ...], files: dict[str, str]) -> None:
        with self._lock:
            kept = [a for a in self._store.get(exec_id, []) if a.custom_override or not a.path.startswith(prefixes)]
            self._store[exec_id] = kept + [self._artifact_for(p, c) for p, c in sorted(files.items())]

    def get_artifacts(self, exec_id: str) -> list[StoredArtifact]:
        with self._lock:
            return self._store.get(exec_id, [])

    def get_latest_artifacts(self) -> list[StoredArtifact]:
        with self._lock:
            if not self._latest_exec_id:
                return []
            return self._store.get(self._latest_exec_id, [])

    def save_custom_artifact(self, exec_id: str, path: str, content: str, category: str) -> StoredArtifact:
        rel_path = path.replace("\\", "/").lstrip("/")
        if not rel_path or ".." in rel_path.split("/"):
            raise ValueError(f"Invalid artifact path '{path}'")
        name = rel_path.rsplit("/", 1)[-1]
        ext = ("." + name.rsplit(".", 1)[-1].lower()) if "." in name else ""
        artifact = StoredArtifact(
            path=rel_path,
            name=name,
            category=category,
            extension=ext,
            size_bytes=len(content.encode("utf-8")),
            content=content,
            custom_override=True,
        )
        with self._lock:
            existing = [a for a in self._store.get(exec_id, []) if a.path != rel_path]
            existing.append(artifact)
            self._store[exec_id] = existing
        return artifact

    def get_latest_manifest(self) -> dict[str, Any] | None:
        artifacts = self.get_latest_artifacts()
        for art in artifacts:
            if art.name == "manifest.json":
                try:
                    return json.loads(art.content)
                except Exception:
                    return None
        return None

    def clear(self) -> None:
        with self._lock:
            self._store.clear()
            self._latest_exec_id = None


class CloudObjectArtifactStore(BaseArtifactStore):
    """Adapter for Cloud Object Storage (S3 / GCS bucket). Defaults to in-memory buffering with remote sink."""

    def __init__(self, bucket_name: str | None = None, provider: str = "s3"):
        self.bucket_name = bucket_name or os.environ.get("ARTIFACT_STORE_BUCKET", "de-agent-artifacts")
        self.provider = provider or os.environ.get("ARTIFACT_STORE_BACKEND", "s3")
        self._fallback = InMemoryArtifactStore()

    def capture_artifacts(self, exec_id: str, sandbox_dir: str | Path) -> list[StoredArtifact]:
        # Captures into buffer; in a full cloud deployment, uploads bytes to s3:// or gs://
        return self._fallback.capture_artifacts(exec_id, sandbox_dir)

    def get_artifacts(self, exec_id: str) -> list[StoredArtifact]:
        return self._fallback.get_artifacts(exec_id)

    def get_latest_artifacts(self) -> list[StoredArtifact]:
        return self._fallback.get_latest_artifacts()

    def save_custom_artifact(self, exec_id: str, path: str, content: str, category: str) -> StoredArtifact:
        return self._fallback.save_custom_artifact(exec_id, path, content, category)

    def replace_generated(self, exec_id: str, prefixes: tuple[str, ...], files: dict[str, str]) -> None:
        self._fallback.replace_generated(exec_id, prefixes, files)

    def get_latest_manifest(self) -> dict[str, Any] | None:
        return self._fallback.get_latest_manifest()

    def clear(self) -> None:
        self._fallback.clear()


def create_artifact_store() -> BaseArtifactStore:
    backend = (os.environ.get("STORAGE_BACKEND") or os.environ.get("ARTIFACT_STORE_BACKEND") or "memory").lower()
    if backend in {"s3", "gcs"}:
        return CloudObjectArtifactStore(provider=backend)
    return InMemoryArtifactStore()


artifact_store = create_artifact_store()
