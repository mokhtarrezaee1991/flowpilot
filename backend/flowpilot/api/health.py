"""Process liveness and dependency readiness endpoints."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Response
from pydantic import BaseModel

from flowpilot.api.dependencies import get_database, get_settings, get_temporal
from flowpilot.api.logging import log_event
from flowpilot.orchestration.temporal import TemporalConnection
from flowpilot.persistence.database import Database
from flowpilot.settings import Settings

router = APIRouter(prefix="/health", tags=["health"])
DependencyStatus = Literal["up", "unavailable", "timeout"]


class Liveness(BaseModel):
    status: Literal["alive"] = "alive"


class Components(BaseModel):
    postgres: DependencyStatus
    temporal: DependencyStatus


class Readiness(BaseModel):
    status: Literal["ready", "not_ready"]
    components: Components


async def probe(
    component: str, check: Callable[[], Awaitable[None]], timeout: float
) -> DependencyStatus:
    outcome: DependencyStatus
    try:
        async with asyncio.timeout(timeout):
            await check()
        return "up"
    except TimeoutError:
        outcome = "timeout"
    except Exception:
        outcome = "unavailable"
    log_event(logging.WARNING, "dependency_check_failed", component=component, outcome=outcome)
    return outcome


@router.get("/live")
async def live() -> Liveness:
    """Check that the API process responds."""
    return Liveness()


@router.get(
    "/ready", responses={503: {"model": Readiness, "description": "Dependency unavailable"}}
)
async def ready(
    response: Response,
    settings: Annotated[Settings, Depends(get_settings)],
    database: Annotated[Database, Depends(get_database)],
    temporal: Annotated[TemporalConnection, Depends(get_temporal)],
) -> Readiness:
    """Check PostgreSQL and the configured Temporal namespace in parallel."""
    postgres, temporal_status = await asyncio.gather(
        probe("postgres", database.check, settings.db_health_timeout),
        probe("temporal", temporal.check, settings.temporal_health_timeout),
    )
    components = Components(postgres=postgres, temporal=temporal_status)
    if postgres == temporal_status == "up":
        return Readiness(status="ready", components=components)
    response.status_code = 503
    return Readiness(status="not_ready", components=components)
