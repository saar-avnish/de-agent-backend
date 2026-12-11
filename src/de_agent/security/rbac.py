"""Whole-project, authorization-only RBAC.

There is no authentication here: identity is asserted by the trusted upstream proxy
(portal gateway / orchestrator agent) through request headers, and this module only
decides what that identity may do. Nothing in this service returns 401.

    X-User-Id          stable user identifier                       (default "anonymous")
    X-User-Email       optional email
    X-User-Role        admin | maintainer | contributor | viewer     (member -> contributor;
                                                                      missing -> viewer)
    X-Upstream-Chain   upstream hops, separated by "," or "->"
    X-Allowed-Domains  CSV of business domains the caller may touch  (default "*")

Deployment requirement: the proxy must strip any client-supplied copies of these headers
and set them itself, otherwise any caller can claim any role.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable
from enum import Enum
from typing import TYPE_CHECKING, Any

from fastapi import Depends, HTTPException, Request
from pydantic import BaseModel, Field, computed_field

if TYPE_CHECKING:  # pragma: no cover
    from de_agent.contracts.result_schema import ExecutionReport
    from de_agent.storage.artifact_store import StoredArtifact


class UserRole(str, Enum):
    ADMIN = "admin"
    MAINTAINER = "maintainer"
    CONTRIBUTOR = "contributor"
    VIEWER = "viewer"


ROLE_ALIASES: dict[str, UserRole] = {"member": UserRole.CONTRIBUTOR}
DEFAULT_ROLE = UserRole.VIEWER
WILDCARD_DOMAIN = "*"

# Single source of truth for the permission matrix.
PERMISSION_MATRIX: dict[str, frozenset[UserRole]] = {
    "can_view": frozenset(UserRole),
    "can_edit_planner": frozenset({UserRole.ADMIN, UserRole.MAINTAINER, UserRole.CONTRIBUTOR}),
    "can_run_pipeline": frozenset({UserRole.ADMIN, UserRole.MAINTAINER, UserRole.CONTRIBUTOR}),
    "can_edit_profiles": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
    "can_init_runtime": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
    "can_request_promotion": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
    "can_approve_production": frozenset({UserRole.ADMIN}),
    "can_view_unmasked_pii": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
    # Human-in-the-loop stage sign-off. Contributors may approve Stages 1-2 (sandbox warehouse only).
    "can_approve_stage_1": frozenset({UserRole.ADMIN, UserRole.MAINTAINER, UserRole.CONTRIBUTOR}),
    "can_approve_stage_2": frozenset({UserRole.ADMIN, UserRole.MAINTAINER, UserRole.CONTRIBUTOR}),
    "can_approve_stage_3": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
    "can_approve_stage_4": frozenset({UserRole.ADMIN}),
    "can_edit_schedules": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
}

# Warehouses each role may synthesize/run against. Contributors are sandbox-only.
ROLE_WAREHOUSES: dict[UserRole, frozenset[str] | None] = {
    UserRole.ADMIN: None,  # unrestricted
    UserRole.MAINTAINER: None,
    UserRole.CONTRIBUTOR: frozenset({"duckdb"}),
    UserRole.VIEWER: frozenset({"duckdb"}),
}

HEADER_USER_ID = "X-User-Id"
HEADER_EMAIL = "X-User-Email"
HEADER_ROLE = "X-User-Role"
HEADER_UPSTREAM_CHAIN = "X-Upstream-Chain"
HEADER_ALLOWED_DOMAINS = "X-Allowed-Domains"

ANONYMOUS_USER_ID = "anonymous"


class AuthorizationError(HTTPException):
    """403 raised for any RBAC denial. Being an HTTPException, FastAPI renders it directly,
    and pipeline code re-raises it instead of recording a failed stage."""

    def __init__(self, detail: str):
        super().__init__(status_code=403, detail=detail)


def normalize_role(raw: str) -> UserRole:
    """Maps a raw header value to a UserRole (case-insensitive, with aliases). Raises ValueError if unknown."""
    value = (raw or "").strip().lower()
    if value in ROLE_ALIASES:
        return ROLE_ALIASES[value]
    return UserRole(value)


def parse_upstream_chain(raw: str | None) -> list[str]:
    if not raw:
        return []
    return [hop.strip() for hop in re.split(r",|->", raw) if hop.strip()]


def parse_allowed_domains(raw: str | None) -> list[str]:
    domains = [d.strip().lower() for d in (raw or "").split(",") if d.strip()]
    if not domains or WILDCARD_DOMAIN in domains:
        return [WILDCARD_DOMAIN]
    return sorted(set(domains))


class ActorContext(BaseModel):
    user_id: str
    email: str | None = None
    role: UserRole
    upstream_layers: list[str] = Field(default_factory=list)
    allowed_domains: list[str] = Field(default_factory=lambda: [WILDCARD_DOMAIN])

    @classmethod
    def system(cls) -> ActorContext:
        """In-process caller (orchestrator / scripts / tests calling the pipeline directly)."""
        return cls(user_id="system", role=UserRole.ADMIN, upstream_layers=["in-process"])

    # ------------------------------------------------------------------ permissions

    def has_permission(self, permission_attr: str) -> bool:
        allowed = PERMISSION_MATRIX.get(permission_attr)
        if allowed is None:
            raise KeyError(f"Unknown RBAC permission '{permission_attr}'")
        return self.role in allowed

    def permissions(self) -> dict[str, bool]:
        return {perm: self.role in allowed for perm, allowed in PERMISSION_MATRIX.items()}

    @computed_field  # type: ignore[prop-decorator]
    @property
    def can_view(self) -> bool:
        return self.has_permission("can_view")

    @computed_field  # type: ignore[prop-decorator]
    @property
    def can_edit_planner(self) -> bool:
        return self.has_permission("can_edit_planner")

    @computed_field  # type: ignore[prop-decorator]
    @property
    def can_run_pipeline(self) -> bool:
        return self.has_permission("can_run_pipeline")

    @computed_field  # type: ignore[prop-decorator]
    @property
    def can_edit_profiles(self) -> bool:
        return self.has_permission("can_edit_profiles")

    @computed_field  # type: ignore[prop-decorator]
    @property
    def can_init_runtime(self) -> bool:
        return self.has_permission("can_init_runtime")

    @computed_field  # type: ignore[prop-decorator]
    @property
    def can_request_promotion(self) -> bool:
        return self.has_permission("can_request_promotion")

    @computed_field  # type: ignore[prop-decorator]
    @property
    def can_approve_production(self) -> bool:
        return self.has_permission("can_approve_production")

    @computed_field  # type: ignore[prop-decorator]
    @property
    def can_view_unmasked_pii(self) -> bool:
        return self.has_permission("can_view_unmasked_pii")

    # ------------------------------------------------------------------ scoped checks

    @property
    def has_all_domains(self) -> bool:
        return WILDCARD_DOMAIN in self.allowed_domains

    def can_access_domain(self, domain: str | None) -> bool:
        if self.has_all_domains:
            return True
        if not domain:
            return False
        return domain.strip().lower() in self.allowed_domains

    def assert_domain_access(self, domain: str | None) -> None:
        if not self.can_access_domain(domain):
            raise AuthorizationError(
                f"RBAC: user '{self.user_id}' ({self.role.value}) may not access domain "
                f"'{domain or 'unknown'}'. Allowed domains ({HEADER_ALLOWED_DOMAINS}): "
                f"{', '.join(self.allowed_domains)}."
            )

    def assert_warehouse_access(self, warehouse: str | None) -> None:
        allowed = ROLE_WAREHOUSES.get(self.role)
        target = (warehouse or "duckdb").strip().lower()
        if allowed is not None and target not in allowed:
            raise AuthorizationError(
                f"RBAC: role '{self.role.value}' may only run against {', '.join(sorted(allowed))}; "
                f"warehouse '{target}' requires Maintainer or Admin role."
            )

    # ------------------------------------------------------------------ response redaction

    def redact_report(self, report: ExecutionReport) -> ExecutionReport:
        """Returns the report as this actor may see it (stored report is never modified)."""
        if self.can_view_unmasked_pii:
            return report
        from de_agent.security.redaction import redact_report

        return redact_report(report)

    def redact_artifacts(
        self,
        artifacts: Iterable[StoredArtifact],
        report: ExecutionReport | None = None,
    ) -> list[dict[str, Any]]:
        """Artifacts as this actor may see them: masks PII fixture values and profiles.yml secrets."""
        if self.can_view_unmasked_pii:
            return [a.model_dump() for a in artifacts]
        from de_agent.security.redaction import pii_columns_from_report, redact_artifacts

        return redact_artifacts(artifacts, pii_columns_from_report(report) if report else set())

    def audit_trace(self) -> dict[str, Any]:
        """Compact identity trace attached to ExecutionReport.actor, StageTrace.details and audit records."""
        return {
            "user_id": self.user_id,
            "email": self.email,
            "role": self.role.value,
            "upstream_layers": list(self.upstream_layers),
            "allowed_domains": list(self.allowed_domains),
        }


def get_current_actor(request: Request) -> ActorContext:
    """FastAPI dependency resolving the caller from trusted upstream proxy headers (never 401)."""
    raw_role = request.headers.get(HEADER_ROLE)
    if raw_role is None or not raw_role.strip():
        role = DEFAULT_ROLE
    else:
        try:
            role = normalize_role(raw_role)
        except ValueError:
            valid = sorted([r.value for r in UserRole] + list(ROLE_ALIASES))
            raise AuthorizationError(
                f"RBAC: unrecognized role '{raw_role}' in {HEADER_ROLE} header. Valid roles: {', '.join(valid)}."
            ) from None

    return ActorContext(
        user_id=(request.headers.get(HEADER_USER_ID) or "").strip() or ANONYMOUS_USER_ID,
        email=(request.headers.get(HEADER_EMAIL) or "").strip() or None,
        role=role,
        upstream_layers=parse_upstream_chain(request.headers.get(HEADER_UPSTREAM_CHAIN)),
        allowed_domains=parse_allowed_domains(request.headers.get(HEADER_ALLOWED_DOMAINS)),
    )


def require_permission(permission_attr: str) -> Callable[..., ActorContext]:
    """Builds a FastAPI dependency that enforces ``permission_attr`` for the resolved actor (403 otherwise)."""
    if permission_attr not in PERMISSION_MATRIX:
        raise KeyError(f"Unknown RBAC permission '{permission_attr}'")

    allowed_roles = sorted(r.value for r in PERMISSION_MATRIX[permission_attr])

    def _dependency(actor: ActorContext = Depends(get_current_actor)) -> ActorContext:
        if not actor.has_permission(permission_attr):
            chain = " -> ".join(actor.upstream_layers) if actor.upstream_layers else "direct"
            raise AuthorizationError(
                f"RBAC: permission '{permission_attr}' denied for user '{actor.user_id}' "
                f"with role '{actor.role.value}' (upstream chain: {chain}). "
                f"Required role(s): {', '.join(allowed_roles)}."
            )
        return actor

    _dependency.__name__ = f"require_{permission_attr}"
    return _dependency


__all__ = [
    "PERMISSION_MATRIX",
    "ROLE_WAREHOUSES",
    "ActorContext",
    "AuthorizationError",
    "UserRole",
    "get_current_actor",
    "normalize_role",
    "parse_allowed_domains",
    "parse_upstream_chain",
    "require_permission",
]
