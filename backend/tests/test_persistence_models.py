"""Verify the intake persistence contract without connecting to PostgreSQL."""

from sqlalchemy import DateTime
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import configure_mappers
from sqlalchemy.schema import CreateIndex, CreateTable

from flowpilot.persistence.models import Base, BusinessAuditEvent, Incident, OutboxMessage


def test_model_contract_compiles_with_postgresql_types_and_named_constraints():
    assert set(Base.metadata.tables) == {
        "monitoring_events",
        "incidents",
        "outbox_messages",
        "business_audit_events",
    }
    dialect = postgresql.dialect()
    for table in Base.metadata.tables.values():
        ddl = str(CreateTable(table).compile(dialect=dialect))
        assert "UUID" in ddl and "TIMESTAMP WITH TIME ZONE" in ddl
        assert all(constraint.name for constraint in table.constraints)
        assert all(column.type.timezone for column in table.c if isinstance(column.type, DateTime))

    (pending_index,) = OutboxMessage.__table__.indexes
    ddl = str(CreateIndex(pending_index).compile(dialect=dialect))
    assert "(available_at, id) WHERE state = 'PENDING'" in ddl
    assert Incident.__table__.c.workflow_id.computed.persisted
    assert BusinessAuditEvent.__table__.c.incident_id.nullable


def test_relationships_configure_without_a_database():
    configure_mappers()
    assert Incident.monitoring_event.property.mapper.local_table.name == "monitoring_events"
    assert OutboxMessage.incident.property.mapper.class_ is Incident
    assert BusinessAuditEvent.incident.property.mapper.class_ is Incident
