"""Verify HTTP deadlines and pool disposal with a controlled blocking probe."""

import asyncio
from threading import Event
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from flowpilot.api.main import create_app
from flowpilot.orchestration.temporal import TemporalConnection
from flowpilot.persistence.database import Database
from flowpilot.settings import Settings


@pytest.mark.asyncio
async def test_stalled_probe_times_out_http_and_drains_before_application_shutdown(monkeypatch):
    settings = Settings(environment="test", db_health_timeout=0.05)
    database = Database(settings)
    temporal = AsyncMock(spec=TemporalConnection)
    probe_started = asyncio.Event()
    shutdown_started = asyncio.Event()
    release_probe = Event()
    loop = asyncio.get_running_loop()
    original_close = database.close

    def blocked_driver_call():
        loop.call_soon_threadsafe(probe_started.set)
        if not release_probe.wait(timeout=10):
            raise RuntimeError("Test did not release the database probe")

    async def close():
        shutdown_started.set()
        await original_close()

    check_connection = Mock(side_effect=blocked_driver_call)
    dispose = Mock(wraps=database.engine.dispose)
    monkeypatch.setattr(database, "_check_connection", check_connection)
    monkeypatch.setattr(database.engine, "dispose", dispose)
    monkeypatch.setattr(database, "close", close)
    app = create_app(
        settings, database_factory=lambda _: database, temporal_factory=lambda _: temporal
    )
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    shutdown = None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
            trust_env=False,
        ) as client:
            first = asyncio.create_task(client.get("/health/ready"))
            await asyncio.wait_for(probe_started.wait(), timeout=2)
            for response in (await asyncio.wait_for(first, 2), await client.get("/health/ready")):
                assert response.status_code == 503
                assert response.json()["components"] == {"postgres": "timeout", "temporal": "up"}
            assert (await client.get("/health/live")).status_code == 200
        check_connection.assert_called_once()

        shutdown = asyncio.create_task(lifespan.__aexit__(None, None, None))
        await asyncio.wait_for(shutdown_started.wait(), timeout=2)
        with pytest.raises(RuntimeError, match="shutting down"):
            await database.check()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(original_close(), timeout=0.05)
        assert not shutdown.done()
        dispose.assert_not_called()
    finally:
        release_probe.set()
        if shutdown is None:
            await lifespan.__aexit__(None, None, None)
        else:
            await asyncio.wait_for(shutdown, timeout=2)

    await original_close()
    temporal.close.assert_awaited_once()
    dispose.assert_called_once()
