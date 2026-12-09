"""Pooled PostgreSQL resources for the FlowPilot application database."""

import asyncio
import logging
from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import URL, create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from flowpilot.settings import Settings

logger = logging.getLogger(__name__)


def application_database_url(settings: Settings) -> URL:
    return URL.create(
        "postgresql+psycopg",
        username=settings.db_user,
        password=settings.db_password.get_secret_value(),
        host=settings.db_host,
        port=settings.db_port,
        database=settings.db_name,
    )


class Database:
    def __init__(self, settings: Settings) -> None:
        self.engine = create_engine(
            application_database_url(settings),
            isolation_level="READ COMMITTED",
            connect_args={
                "connect_timeout": settings.db_connect_timeout,
                "options": "-c search_path=public -c timezone=UTC",
            },
            pool_size=5,
            max_overflow=5,
            pool_timeout=settings.db_connect_timeout,
            pool_pre_ping=True,
            hide_parameters=True,
        )
        self.session_factory = sessionmaker(self.engine, expire_on_commit=False)
        self._health_timeout = settings.db_health_timeout
        self._health_task: asyncio.Task[None] | None = None
        self._close_task: asyncio.Task[None] | None = None

    @contextmanager
    def session(self) -> Iterator[Session]:
        # Session exit closes the session and rolls back an unfinished transaction.
        with self.session_factory() as session:
            yield session

    async def check(self) -> None:
        if self._close_task is not None:
            raise RuntimeError("Database is shutting down")
        # A timed-out request must not spawn another blocking probe behind the first one.
        if self._health_task is None or self._health_task.done():
            self._health_task = asyncio.create_task(asyncio.to_thread(self._check_connection))
            self._health_task.add_done_callback(self._retrieve_task_exception)
        await asyncio.shield(self._health_task)

    def _check_connection(self) -> None:
        with self.engine.connect() as connection:
            connection.execute(
                text("SELECT set_config('statement_timeout', :timeout, true)"),
                {"timeout": f"{max(1, int(self._health_timeout * 1000))}ms"},
            )
            connection.execute(text("SELECT 1"))

    @staticmethod
    def _retrieve_task_exception(task: asyncio.Task[None]) -> None:
        # Retrieve exceptions even when all callers have timed out or been cancelled.
        if not task.cancelled():
            task.exception()

    async def close(self) -> None:
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close_resources())
            self._close_task.add_done_callback(self._retrieve_task_exception)
        # A cancelled caller must not cancel the shared drain or pool disposal.
        await asyncio.shield(self._close_task)

    async def _close_resources(self) -> None:
        probe = self._health_task
        if probe is not None:
            _, pending = await asyncio.wait({probe}, timeout=self._health_timeout)
            if pending:
                logger.warning("PostgreSQL shutdown is waiting for an in-flight health probe")
            await asyncio.gather(probe, return_exceptions=True)
        await asyncio.to_thread(self.engine.dispose)
