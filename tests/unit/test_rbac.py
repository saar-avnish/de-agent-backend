import pytest

from de_agent.security.rbac import (
    PERMISSION_MATRIX,
    ActorContext,
    UserRole,
    normalize_role,
    parse_allowed_domains,
    parse_upstream_chain,
)


@pytest.mark.parametrize(
    ("raw", "role"),
    [("ADMIN", UserRole.ADMIN), (" maintainer ", UserRole.MAINTAINER), ("member", UserRole.CONTRIBUTOR)],
)
def test_normalize_role(raw: str, role: UserRole) -> None:
    assert normalize_role(raw) is role


def test_normalize_role_rejects_unknown() -> None:
    with pytest.raises(ValueError):
        normalize_role("superuser")


def test_parse_upstream_chain() -> None:
    assert parse_upstream_chain("gateway -> oauth2-proxy, ingress") == ["gateway", "oauth2-proxy", "ingress"]
    assert parse_upstream_chain(None) == []


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(None, ["*"]), ("", ["*"]), ("Sales, finance,sales", ["finance", "sales"]), ("sales,*", ["*"])],
)
def test_parse_allowed_domains(raw: str | None, expected: list[str]) -> None:
    assert parse_allowed_domains(raw) == expected


def test_only_admin_approves_production() -> None:
    assert PERMISSION_MATRIX["can_approve_production"] == frozenset({UserRole.ADMIN})


@pytest.mark.parametrize("role", list(UserRole))
def test_permissions_follow_matrix(role: UserRole) -> None:
    actor = ActorContext(user_id="u", role=role)
    assert actor.permissions() == {perm: role in allowed for perm, allowed in PERMISSION_MATRIX.items()}


def test_domain_access() -> None:
    actor = ActorContext(user_id="u", role=UserRole.CONTRIBUTOR, allowed_domains=["sales"])
    assert actor.can_access_domain("Sales ")
    assert not actor.can_access_domain("finance")
    assert not actor.can_access_domain(None)
    assert ActorContext(user_id="u", role=UserRole.VIEWER).can_access_domain("anything")
