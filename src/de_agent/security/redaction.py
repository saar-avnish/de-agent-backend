"""Response-time redaction for actors without ``can_view_unmasked_pii`` (viewer / contributor).

Stored reports and artifacts are never modified; callers receive redacted copies.

* Report: Stage 1 ``pii_governance`` column and pii_type values, and the matching rows of the
  PII table embedded in the Stage 4 ``PR_SUMMARY.md`` body.
* Artifacts: PII column values inside dbt unit-test fixture rows, and literal connection
  values (credentials, hosts, accounts, file paths) in ``profiles.yml``.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

import yaml

from de_agent.contracts.result_schema import ExecutionReport, StageTrace
from de_agent.storage.artifact_store import StoredArtifact

MASK = "***MASKED***"
STAGE_1_PREFIX = "Stage 1:"
PII_MASKED_FIELDS = ("column", "pii_type")

SENSITIVE_PROFILE_KEYS = frozenset(
    {
        "account",
        "user",
        "username",
        "password",
        "pass",
        "token",
        "host",
        "port",
        "path",
        "keyfile",
        "keyfile_json",
        "private_key",
        "private_key_path",
        "private_key_passphrase",
        "client_id",
        "client_secret",
        "refresh_token",
        "token_uri",
        "oauth_client_id",
        "oauth_client_secret",
        "connection_string",
        "dsn",
    }
)


def _stage1(report: ExecutionReport) -> StageTrace | None:
    return next((s for s in report.stages if s.stage_name.startswith(STAGE_1_PREFIX)), None)


def pii_columns_from_report(report: ExecutionReport) -> set[str]:
    stage = _stage1(report)
    if stage is None:
        return set()
    return {str(p.get("column")) for p in stage.details.get("pii_governance", []) if p.get("column")}


def redact_report(report: ExecutionReport) -> ExecutionReport:
    masked = report.model_copy(deep=True)
    stage = _stage1(masked)
    pii_entries = list(stage.details.get("pii_governance") or []) if stage else []
    if stage is not None and pii_entries:
        stage.details["pii_governance"] = [
            {**entry, **{f: MASK for f in PII_MASKED_FIELDS if f in entry}} for entry in pii_entries
        ]
    if stage is not None:
        stage.details["pii_masked"] = True

    # PR_SUMMARY.md embeds a "| model | column | pii_type |" table.
    pr = (masked.gate_4.details.get("pull_request") if masked.gate_4 else None) or None
    if isinstance(pr, dict) and pr.get("pr_body") and pii_entries:
        body: str = pr["pr_body"]
        for entry in pii_entries:
            original = f"| `{entry.get('model')}` | `{entry.get('column')}` | {entry.get('pii_type')} |"
            body = body.replace(original, f"| `{entry.get('model')}` | `{MASK}` | {MASK} |")
        pr["pr_body"] = body
    return masked


# ---------------------------------------------------------------------- artifacts


def _mask_rows(rows: Any, pii_columns: set[str]) -> bool:
    changed = False
    if isinstance(rows, list):
        for row in rows:
            if isinstance(row, dict):
                for col in pii_columns & set(row):
                    row[col] = MASK
                    changed = True
    return changed


def _mask_unit_test_yaml(content: str, pii_columns: set[str]) -> str:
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


def _redact_profile_values(node: Any) -> bool:
    """Masks literal sensitive values; env_var() references are kept since they disclose nothing."""
    changed = False
    if isinstance(node, dict):
        for key, value in node.items():
            if str(key).lower() in SENSITIVE_PROFILE_KEYS and not isinstance(value, (dict, list)):
                if value is not None and "env_var(" not in str(value) and value != MASK:
                    node[key] = MASK
                    changed = True
            else:
                changed |= _redact_profile_values(value)
    elif isinstance(node, list):
        for item in node:
            changed |= _redact_profile_values(item)
    return changed


def redact_profiles_yaml(content: str) -> str:
    try:
        doc = yaml.safe_load(content)
    except yaml.YAMLError:
        # Unparseable: never risk leaking it.
        return "# profiles.yml redacted by role policy (unparseable YAML)\n"
    if not isinstance(doc, dict):
        return content
    if not _redact_profile_values(doc):
        return content
    return "# Connection values redacted by role policy\n" + yaml.safe_dump(doc, sort_keys=False)


def redact_artifacts(artifacts: Iterable[StoredArtifact], pii_columns: set[str]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for art in artifacts:
        data = art.model_dump()
        content = art.content
        if art.name == "profiles.yml":
            content = redact_profiles_yaml(content)
            if content != art.content:
                data["secrets_redacted"] = True
        elif pii_columns and art.category == "yaml":
            content = _mask_unit_test_yaml(content, pii_columns)
            if content != art.content:
                data["pii_masked"] = True
        if content != art.content:
            data["content"] = content
            data["size_bytes"] = len(content.encode("utf-8"))
        out.append(data)
    return out
