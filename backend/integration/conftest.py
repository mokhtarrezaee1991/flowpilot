"""Disposable PostgreSQL schemas shared by the live application tests."""

from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from pydantic import SecretStr
from sqlalchemy import create_engine, text
from sqlalchemy.schema import CreateSchema, DropSchema

from flowpilot.persistence.database import application_database_url
from flowpilot.settings import Settings

REVISION = "0002_outbox_relay_persistence"
ALEMBIC_INI = Path(__file__).resolve().parents[1] / "alembic.ini"


@pytest.fixture
def disposable_schema():
    settings = Settings(
        environment="test",
        db_host="127.0.0.1",
        db_port=5432,
        db_password=SecretStr("local-app-only"),
    )
    url = application_database_url(settings)
    schema = f"flowpilot_test_{uuid4().hex}"
    bootstrap = create_engine(url, connect_args={"connect_timeout": settings.db_connect_timeout})
    engine = create_engine(
        url,
        isolation_level="READ COMMITTED",
        connect_args={
            "connect_timeout": settings.db_connect_timeout,
            "options": f"-c search_path={schema} -c timezone=UTC -c statement_timeout=10000",
        },
    )
    created = False
    try:
        with bootstrap.begin() as connection:
            target = connection.execute(text("SELECT current_database(), current_user")).one()
            assert target == ("flowpilot", "flowpilot_app")
            connection.execute(CreateSchema(schema))
        created = True
        yield engine, schema
    finally:
        engine.dispose()
        try:
            if created:
                with bootstrap.begin() as connection:
                    connection.execute(DropSchema(schema, cascade=True))
        finally:
            bootstrap.dispose()


@pytest.fixture
def run_migration():
    def migrate(target, operation, *args):
        engine, schema = target
        with engine.begin() as connection:
            config = Config(
                str(ALEMBIC_INI), attributes={"connection": connection, "test_schema": schema}
            )
            operation(config, *args)
            return MigrationContext.configure(connection).get_current_revision()

    return migrate


@pytest.fixture
def migrated_engine(disposable_schema, run_migration):
    assert run_migration(disposable_schema, command.upgrade, "head") == REVISION
    return disposable_schema[0]
