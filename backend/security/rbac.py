"""Multi-Layer RBAC context propagation for the FastAPI control plane.

Identity is asserted by an upstream gateway / IDE shell via request headers:

    X-User-Role       admin | maintainer | contributor | viewer   ("member" -> contributor)
    X-User-Id         stable user identifier
    X-User-Email      optional email
    X-Upstream-Chain  comma-separated list of upstream services/hops the request traversed

When ``RBAC_ENFORCE_STRICT`` is unset or ``"false"`` a request without ``X-User-Role``
resolves to ``admin`` so existing unauthenticated clients and test suites keep working.
With ``RBAC_ENFORCE_STRICT="true"`` a missing role resolves to least-privilege ``viewer``.
"""
from __future__ import annotations

import os
from enum import Enum
from typing import Callable, Dict, List, Optional

from fastapi import HTTPException, Request
from pydantic import BaseModel, Field, computed_field


class UserRole(str, Enum):
    ADMIN = "admin"
    MAINTAINER = "maintainer"
    CONTRIBUTOR = "contributor"
    VIEWER = "viewer"


ROLE_ALIASES: Dict[str, UserRole] = {
    "member": UserRole.CONTRIBUTOR,
}

# Single source of truth for the permission matrix.
PERMISSION_MATRIX: Dict[str, frozenset[UserRole]] = {
    "can_view": frozenset(UserRole),
    "can_edit_planner": frozenset({UserRole.ADMIN, UserRole.MAINTAINER, UserRole.CONTRIBUTOR}),
    "can_run_pipeline": frozenset({UserRole.ADMIN, UserRole.MAINTAINER, UserRole.CONTRIBUTOR}),
    "can_edit_profiles": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
    "can_init_runtime": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
    "can_request_promotion": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
    "can_approve_production": frozenset({UserRole.ADMIN}),
    "can_view_unmasked_pii": frozenset({UserRole.ADMIN, UserRole.MAINTAINER}),
}

HEADER_ROLE = "X-User-Role"
HEADER_USER_ID = "X-User-Id"
HEADER_EMAIL = "X-User-Email"
HEADER_UPSTREAM_CHAIN = "X-Upstream-Chain"

ANONYMOUS_USER_ID = "anonymous"


def normalize_role(raw: str) -> UserRole:
    """Maps a raw header value to a UserRole (case-insensitive, with aliases). Raises ValueError if unknown."""
    value = (raw or "").strip().lower()
    if value in ROLE_ALIASES:
        return ROLE_ALIASES[value]
    return UserRole(value)


def is_strict_mode() -> bool:
    return os.environ.get("RBAC_ENFORCE_STRICT", "false").strip().lower() == "true"


def parse_upstream_chain(raw: Optional[str]) -> List[str]:
    if not raw:
        return []
    return [hop.strip() for hop in raw.split(",") if hop.strip()]


class ActorContext(BaseModel):
    user_id: str
    email: Optional[str] = None
    role: UserRole
    upstream_layers: List[str] = Field(default_factory=list)

    def has_permission(self, permission_attr: str) -> bool:
        allowed = PERMISSION_MATRIX.get(permission_attr)
        if allowed is None:
            raise KeyError(f"Unknown RBAC permission '{permission_attr}'")
        return self.role in allowed

    @computed_field
    @property
    def can_view(self) -> bool:
        return self.has_permission("can_view")

    @computed_field
    @property
    def can_edit_planner(self) -> bool:
        return self.has_permission("can_edit_planner")

    @computed_field
    @property
    def can_run_pipeline(self) -> bool:
        return self.has_permission("can_run_pipeline")

    @computed_field
    @property
    def can_edit_profiles(self) -> bool:
        return self.has_permission("can_edit_profiles")

    @computed_field
    @property
    def can_init_runtime(self) -> bool:
        return self.has_permission("can_init_runtime")

    @computed_field
    @property
    def can_request_promotion(self) -> bool:
        return self.has_permission("can_request_promotion")

    @computed_field
    @property
    def can_approve_production(self) -> bool:
        return self.has_permission("can_approve_production")

    @computed_field
    @property
    def can_view_unmasked_pii(self) -> bool:
        return self.has_permission("can_view_unmasked_pii")

    def permissions(self) -> Dict[str, bool]:
        return {perm: self.role in allowed for perm, allowed in PERMISSION_MATRIX.items()}

    def audit_trace(self) -> Dict[str, object]:
        """Compact identity trace attached to ExecutionReport.actor and audit records."""
        return {
            "user_id": self.user_id,
            "email": self.email,
            "role": self.role.value,
            "upstream_layers": list(self.upstream_layers),
        }


def get_current_actor(request: Request) -> ActorContext:
    """FastAPI dependency resolving the calling actor from upstream identity headers."""
    raw_role = request.headers.get(HEADER_ROLE)
    if raw_role is None or not raw_role.strip():
        role = UserRole.VIEWER if is_strict_mode() else UserRole.ADMIN
    else:
        try:
            role = normalize_role(raw_role)
        except ValueError:
            valid = sorted([r.value for r in UserRole] + list(ROLE_ALIASES))
            raise HTTPException(
                status_code=403,
                detail=f"RBAC: unrecognized role '{raw_role}' in {HEADER_ROLE} header. Valid roles: {', '.join(valid)}.",
            )

    user_id = (request.headers.get(HEADER_USER_ID) or "").strip() or ANONYMOUS_USER_ID
    email = (request.headers.get(HEADER_EMAIL) or "").strip() or None

    return ActorContext(
        user_id=user_id,
        email=email,
        role=role,
        upstream_layers=parse_upstream_chain(request.headers.get(HEADER_UPSTREAM_CHAIN)),
    )


def require_permission(permission_attr: str) -> Callable[[Request], ActorContext]:
    """Builds a FastAPI dependency that resolves the actor and enforces ``permission_attr`` (403 otherwise)."""
    if permission_attr not in PERMISSION_MATRIX:
        raise KeyError(f"Unknown RBAC permission '{permission_attr}'")

    allowed_roles = sorted(r.value for r in PERMISSION_MATRIX[permission_attr])

    def _dependency(request: Request) -> ActorContext:
        actor = get_current_actor(request)
        if not actor.has_permission(permission_attr):
            chain = " -> ".join(actor.upstream_layers) if actor.upstream_layers else "direct"
            raise HTTPException(
                status_code=403,
                detail=(
                    f"RBAC: permission '{permission_attr}' denied for user '{actor.user_id}' "
                    f"with role '{actor.role.value}' (upstream chain: {chain}). "
                    f"Required role(s): {', '.join(allowed_roles)}."
                ),
            )
        return actor

    _dependency.__name__ = f"require_{permission_attr}"
    return _dependency


__all__ = [
    "UserRole",
    "ActorContext",
    "PERMISSION_MATRIX",
    "get_current_actor",
    "require_permission",
    "normalize_role",
    "is_strict_mode",
]
