"""Exercise backend resources against the local Compose stack."""

import asyncio

import httpx
import pytest
from sqlalchemy import text

from flowpilot.api.main import create_app
from flowpilot.settings import Settings


@pytest.mark.asyncio
async def test_live_dependencies_through_app_lifespan():
    app = create_app(Settings(environment="test"))

    def assert_database_identity():
        with app.state.database.session() as session, session.begin():
            identity = session.execute(text("SELECT current_database(), current_user"))
            assert identity.one() == ("flowpilot", "flowpilot_app")

    async with app.router.lifespan_context(app):
        await asyncio.to_thread(assert_database_identity)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
            trust_env=False,
        ) as client:
            response = await client.get("/health/ready")
        assert response.status_code == 200
        assert response.json() == {
            "status": "ready",
            "components": {"postgres": "up", "temporal": "up"},
        }
        temporal = app.state.temporal
        assert await temporal.client() is await temporal.client()

    with pytest.raises(RuntimeError, match="closed"):
        await temporal.client()
