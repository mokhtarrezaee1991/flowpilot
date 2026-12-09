"""Run migrations against the FlowPilot database with the application role."""

import re

from alembic import context
from sqlalchemy import Connection, create_engine, text
from sqlalchemy.pool import NullPool

from flowpilot.persistence.database import application_database_url
from flowpilot.persistence.models import Base
from flowpilot.settings import load_settings


def migrate(connection: Connection, schema: str) -> None:
    if connection.dialect.name != "postgresql" or connection.dialect.default_schema_name != schema:
        raise RuntimeError(
            "Alembic requires a PostgreSQL connection initialized in its target schema"
        )
    context.configure(
        connection=connection,
        target_metadata=Base.metadata,
        compare_type=True,
        compare_server_default=True,
    )
    with context.begin_transaction():
        target = connection.execute(
            text("SELECT current_database(), current_user, current_schema()")
        ).one()
        if target != ("flowpilot", "flowpilot_app", schema):
            raise RuntimeError(
                "Alembic requires the FlowPilot application database, role and schema"
            )
        context.run_migrations()


if context.is_offline_mode():
    raise RuntimeError(
        "FlowPilot migrations require a live connection for database identity checks"
    )

config = context.config
connection = config.attributes.get("connection")
schema = config.attributes.get("test_schema", "public")
if schema != "public" and (
    connection is None or re.fullmatch(r"flowpilot_test_[0-9a-f]{32}", schema) is None
):
    raise RuntimeError("Only public or an explicitly supplied disposable test schema is supported")

if connection is not None:
    migrate(connection, schema)
else:
    settings = load_settings()
    engine = create_engine(
        application_database_url(settings),
        poolclass=NullPool,
        hide_parameters=True,
        connect_args={
            "connect_timeout": settings.db_connect_timeout,
            "options": "-c search_path=public -c timezone=UTC",
        },
    )
    try:
        with engine.connect() as connection:
            migrate(connection, "public")
    finally:
        engine.dispose()
