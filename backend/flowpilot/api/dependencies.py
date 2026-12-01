"""Request dependencies for lifespan-owned backend resources."""

from collections.abc import Iterator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.orm import Session

from flowpilot.orchestration.temporal import TemporalConnection
from flowpilot.persistence.database import Database
from flowpilot.settings import Settings


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_database(request: Request) -> Database:
    return request.app.state.database


def get_temporal(request: Request) -> TemporalConnection:
    return request.app.state.temporal


def get_db_session(
    database: Annotated[Database, Depends(get_database)],
) -> Iterator[Session]:
    with database.session() as session:
        yield session
