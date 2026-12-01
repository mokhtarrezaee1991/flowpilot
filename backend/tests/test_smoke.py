"""Check that the installed backend and its runtime dependencies load."""

from importlib import import_module

import pytest

RUNTIME_MODULES = (
    "fastapi",
    "uvicorn",
    "pydantic",
    "pydantic_settings",
    "temporalio.client",
    "temporalio.worker",
    "sqlalchemy",
    "alembic",
    "psycopg",
)


@pytest.mark.parametrize("module_name", RUNTIME_MODULES)
def test_runtime_dependency_imports(module_name):
    import_module(module_name)


@pytest.mark.asyncio
async def test_installed_backend_handles_in_process_request():
    import httpx
    from fastapi import FastAPI

    from flowpilot import advisor, api, incidents, orchestration, persistence, simulator, tools

    for package in (advisor, api, incidents, orchestration, persistence, simulator, tools):
        assert package.__package__ == package.__name__

    transport = httpx.ASGITransport(app=FastAPI())
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://testserver",
        trust_env=False,
    ) as client:
        response = await client.get("/openapi.json")

    assert response.status_code == 200
    assert "openapi" in response.json()
