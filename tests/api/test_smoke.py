"""Fast API smoke tests (no dbt invocation). End-to-end coverage lives in de-agent-tests."""

import pytest
from fastapi.testclient import TestClient

from de_agent.main import app


@pytest.fixture(scope="module")
def client() -> TestClient:
    return TestClient(app)


def test_health(client: TestClient) -> None:
    body = client.get("/health").json()
    assert body["status"] == "HEALTHY"
    assert body["stage_max"] == "Stage 4"


def test_no_auth_routes(client: TestClient) -> None:
    paths = {getattr(route, "path", "") for route in app.routes}
    assert "/health" in paths
    assert not any("/auth" in p or "login" in p for p in paths)


def test_missing_role_header_is_viewer_and_denied_with_403(client: TestClient) -> None:
    resp = client.post("/api/dbt/init", json={"warehouse": "duckdb", "project_name": "p"})
    assert resp.status_code == 403


def test_unsupported_warehouse_is_400(client: TestClient) -> None:
    resp = client.post(
        "/api/dbt/init",
        json={"warehouse": "oracle", "project_name": "p"},
        headers={"X-User-Role": "admin"},
    )
    assert resp.status_code == 400
    assert "Unsupported warehouse" in resp.json()["detail"]


def test_unknown_role_header_is_403(client: TestClient) -> None:
    resp = client.get("/api/dbt/runtime", headers={"X-User-Role": "superuser"})
    assert resp.status_code == 403
