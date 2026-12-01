"""Exercise the API factory and lifespan without external services."""

import asyncio
from contextlib import contextmanager
from typing import Annotated

import httpx
import pytest
import pytest_asyncio
from fastapi import Depends, HTTPException

from flowpilot.api.dependencies import get_db_session
from flowpilot.api.main import create_app
from flowpilot.settings import Settings

PRIVATE_TEXT = "postgresql://private-user:credential-marker@private-db"


class Dependency:
    def __init__(self):
        self.failure = None
        self.calls = 0
        self.closed = False
        self.session_open = False

    async def check(self):
        self.calls += 1
        if self.failure == "unavailable":
            raise RuntimeError(PRIVATE_TEXT)
        if self.failure == "timeout":
            await asyncio.Event().wait()

    async def close(self):
        self.closed = True

    @contextmanager
    def session(self):
        self.session_open = True
        try:
            yield "test-session"
        finally:
            self.session_open = False


@pytest_asyncio.fixture
async def api():
    database, temporal = Dependency(), Dependency()
    app = create_app(
        Settings(environment="test", db_health_timeout=0.05, temporal_health_timeout=0.05),
        database_factory=lambda _: database,
        temporal_factory=lambda _: temporal,
    )

    @app.get("/test-session")
    def session_route(session: Annotated[str, Depends(get_db_session)]):
        assert database.session_open
        return {"session": session}

    @app.get("/test-error/{status}")
    async def broken(status: int):
        if status == 409:
            raise HTTPException(409, detail=PRIVATE_TEXT)
        if status in {401, 429, 503}:
            header = {"wWw-AuThEnTiCaTe": "Bearer"} if status == 401 else {"retry-after": "5"}
            raise HTTPException(
                status,
                detail=PRIVATE_TEXT,
                headers={
                    **header,
                    "Authorization": PRIVATE_TEXT,
                    "Set-Cookie": PRIVATE_TEXT,
                    "X-Debug": PRIVATE_TEXT,
                },
            )
        raise RuntimeError(PRIVATE_TEXT)

    assert not hasattr(app.state, "database")
    async with app.router.lifespan_context(app):
        assert database.calls == temporal.calls == 0
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
            trust_env=False,
        ) as client:
            yield client, database, temporal
    assert database.closed and temporal.closed
    assert not hasattr(app.state, "database")
    assert not hasattr(app.state, "temporal")


@pytest.mark.asyncio
async def test_live_and_openapi_without_dependency_probes(api):
    client, database, temporal = api
    live = await client.get("/health/live")
    schema = await client.get("/openapi.json")
    assert live.status_code == 200 and live.json() == {"status": "alive"}
    assert schema.status_code == 200
    assert schema.json()["info"]["title"] == "FlowPilot"
    assert "503" in schema.json()["paths"]["/health/ready"]["get"]["responses"]
    assert database.calls == temporal.calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("postgres", "temporal", "expected_code", "expected_components"),
    [
        (None, None, 200, {"postgres": "up", "temporal": "up"}),
        ("unavailable", None, 503, {"postgres": "unavailable", "temporal": "up"}),
        (None, "unavailable", 503, {"postgres": "up", "temporal": "unavailable"}),
        ("timeout", "timeout", 503, {"postgres": "timeout", "temporal": "timeout"}),
    ],
)
async def test_readiness(api, caplog, postgres, temporal, expected_code, expected_components):
    client, database, temporal_service = api
    database.failure = postgres
    temporal_service.failure = temporal
    async with asyncio.timeout(1):
        response = await client.get("/health/ready")
    assert response.status_code == expected_code
    assert response.json() == {
        "status": "ready" if expected_code == 200 else "not_ready",
        "components": expected_components,
    }
    assert database.calls == temporal_service.calls == 1
    assert PRIVATE_TEXT not in caplog.text


@pytest.mark.asyncio
async def test_database_session_dependency_closes_after_request(api):
    client, database, _ = api
    response = await client.get("/test-session")
    assert response.status_code == 200
    assert response.json() == {"session": "test-session"}
    assert not database.session_open


@pytest.mark.asyncio
async def test_application_factory_honors_explicit_environment_overrides(monkeypatch):
    monkeypatch.setenv("FLOWPILOT_APP_NAME", "FlowPilot test override")
    monkeypatch.setenv("FLOWPILOT_APP_VERSION", "2.3.4")
    app = create_app()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
        trust_env=False,
    ) as client:
        response = await client.get("/openapi.json")
    assert response.status_code == 200
    assert response.json()["info"] == {"title": "FlowPilot test override", "version": "2.3.4"}


@pytest.mark.asyncio
async def test_method_not_allowed_preserves_allow(api):
    client, _, _ = api
    response = await client.post("/health/live")
    assert response.status_code == 405
    assert response.headers["allow"] == "GET"
    assert response.json() == {"error": {"code": "http_error", "message": "Method Not Allowed"}}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "name", "value"),
    [(401, "www-authenticate", "Bearer"), (429, "retry-after", "5"), (503, "retry-after", "5")],
)
async def test_http_errors_preserve_only_safe_protocol_headers(api, status, name, value):
    client, _, _ = api
    response = await client.get(f"/test-error/{status}")
    assert response.status_code == status
    assert response.headers[name] == value
    assert {"authorization", "set-cookie", "x-debug"}.isdisjoint(response.headers)
    assert "credential-marker" not in response.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("path", "status", "code"),
    [
        ("/test-error/500", 500, "internal_error"),
        ("/test-error/409", 409, "http_error"),
        ("/test-error/credential-marker", 422, "invalid_request"),
        ("/missing", 404, "http_error"),
    ],
)
async def test_error_responses_hide_input_and_exception_details(api, caplog, path, status, code):
    client, _, _ = api
    response = await client.get(path)
    assert response.status_code == status
    assert response.json()["error"]["code"] == code
    if status == 404:
        assert response.json()["error"]["message"] == "Not Found"
    assert "credential-marker" not in response.text
    assert "credential-marker" not in caplog.text


@pytest.mark.asyncio
async def test_lifespan_cleans_up_if_temporal_resource_creation_fails():
    database = Dependency()

    def broken_factory(_settings):
        raise RuntimeError(PRIVATE_TEXT)

    app = create_app(
        Settings(), database_factory=lambda _: database, temporal_factory=broken_factory
    )
    with pytest.raises(RuntimeError, match="FlowPilot API resource lifecycle failed") as error:
        async with app.router.lifespan_context(app):
            pytest.fail("startup should have failed")
    assert database.closed
    assert PRIVATE_TEXT not in str(error.value)
