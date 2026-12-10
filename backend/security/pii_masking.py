"""Response-time PII masking for actors without ``can_view_unmasked_pii``.

Stored reports and artifacts are never modified; callers receive masked copies.
Masked: the Stage 1 PII governance column names, and the values of PII columns inside
dbt unit-test fixture rows (``given[].rows`` / ``expect.rows``) in YAML artifacts.
"""
from __future__ import annotations

from typing import Any, Dict, Iterable, List, Set

import yaml

from backend.contracts.result_schema import ExecutionReport
from backend.storage.artifact_store import StoredArtifact

MASK = "***MASKED***"
STAGE_1_PREFIX = "Stage 1:"


def pii_columns_from_report(report: ExecutionReport) -> Set[str]:
    for stage in report.stages:
        if stage.stage_name.startswith(STAGE_1_PREFIX):
            return {str(p.get("column")) for p in stage.details.get("pii_governance", []) if p.get("column")}
    return set()


def mask_report(report: ExecutionReport) -> ExecutionReport:
    masked = report.model_copy(deep=True)
    for stage in masked.stages:
        if stage.stage_name.startswith(STAGE_1_PREFIX) and stage.details.get("pii_governance"):
            stage.details["pii_governance"] = [
                {**entry, "column": MASK} for entry in stage.details["pii_governance"]
            ]
            stage.details["pii_masked"] = True
    return masked


def _mask_rows(rows: Any, pii_columns: Set[str]) -> bool:
    changed = False
    if isinstance(rows, list):
        for row in rows:
            if isinstance(row, dict):
                for col in pii_columns & set(row):
                    row[col] = MASK
                    changed = True
    return changed


def _mask_yaml(content: str, pii_columns: Set[str]) -> str:
    try:
        doc = yaml.safe_load(content)
    except yaml.YAMLError:
        return content
    if not isinstance(doc, dict) or not isinstance(doc.get("unit_tests"), list):
        return content
    changed = False
    for ut in doc["unit_tests"]:
        if not isinstance(ut, dict):
            continue
        for given in ut.get("given") or []:
            if isinstance(given, dict):
                changed |= _mask_rows(given.get("rows"), pii_columns)
        expect = ut.get("expect")
        if isinstance(expect, dict):
            changed |= _mask_rows(expect.get("rows"), pii_columns)
    return yaml.safe_dump(doc, sort_keys=False) if changed else content


def mask_artifacts(artifacts: Iterable[StoredArtifact], pii_columns: Set[str]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for art in artifacts:
        data = art.model_dump()
        if pii_columns and art.category == "yaml":
            masked = _mask_yaml(art.content, pii_columns)
            if masked is not art.content:
                data["content"] = masked
                data["size_bytes"] = len(masked.encode("utf-8"))
                data["pii_masked"] = True
        out.append(data)
    return out
