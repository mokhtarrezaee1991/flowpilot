"""Run migrations and storage invariants in isolated PostgreSQL schemas."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta, timezone
from threading import Barrier
from uuid import uuid4

import pytest
from alembic import command
from sqlalchemy import (
    CheckConstraint,
    ForeignKeyConstraint,
    UniqueConstraint,
    func,
    inspect,
    select,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from flowpilot.persistence.models import (
    Base,
    BusinessAuditEvent,
    Incident,
    MonitoringEvent,
    OutboxMessage,
)

REVISION = "0002_outbox_relay_persistence"


def test_migration_round_trip_and_metadata(disposable_schema, run_migration):
    engine, _ = disposable_schema
    assert inspect(engine).get_table_names() == []
    assert run_migration(disposable_schema, command.upgrade, "head") == REVISION
    assert run_migration(disposable_schema, command.upgrade, "head") == REVISION
    inspector = inspect(engine)
    assert set(inspector.get_table_names()) == set(Base.metadata.tables) | {"alembic_version"}
    for table in Base.metadata.tables.values():
        columns = inspector.get_columns(table.name)
        assert [(c["name"], c["nullable"]) for c in columns] == [
            (c.name, c.nullable) for c in table.c
        ]
        assert inspector.get_pk_constraint(table.name)["name"] == table.primary_key.name
        assert {
            ix["name"]
            for ix in inspector.get_indexes(table.name)
            if not ix.get("duplicates_constraint")
        } == {ix.name for ix in table.indexes}
        assert {ck["name"] for ck in inspector.get_check_constraints(table.name)} == {
            ck.name for ck in table.constraints if isinstance(ck, CheckConstraint)
        }
        assert {fk["name"] for fk in inspector.get_foreign_keys(table.name)} == {
            fk.name for fk in table.constraints if isinstance(fk, ForeignKeyConstraint)
        }
        assert {uq["name"] for uq in inspector.get_unique_constraints(table.name)} == {
            uq.name for uq in table.constraints if isinstance(uq, UniqueConstraint)
        }
    assert run_migration(disposable_schema, command.check) == REVISION
    assert run_migration(disposable_schema, command.downgrade, "base") is None
    assert inspect(engine).get_table_names() == ["alembic_version"]
    assert run_migration(disposable_schema, command.upgrade, "head") == REVISION
    assert run_migration(disposable_schema, command.check) == REVISION


def test_migration_refuses_a_mismatched_target_schema(disposable_schema, run_migration):
    engine, _ = disposable_schema
    with pytest.raises(RuntimeError, match="initialized in its target schema"):
        run_migration((engine, f"flowpilot_test_{uuid4().hex}"), command.upgrade, "head")
    assert inspect(engine).get_table_names() == []


def event_values(fingerprint="a" * 64, **overrides):
    return {
        "run_id": "simulation-1",
        "source_id": "monitor-1",
        "event_id": "event-1",
        "asset_id": "app-server",
        "kind": "APPLICATION_UNAVAILABLE",
        "symptom": "Service unavailable",
        "payload_fingerprint": fingerprint,
        "occurred_at": datetime(2026, 12, 9, 12, tzinfo=timezone(timedelta(hours=2))),
        **overrides,
    }


@pytest.mark.parametrize(
    ("fingerprints", "expected"),
    [
        (("a" * 64, "a" * 64), {"accepted", "duplicate"}),
        (("a" * 64, "b" * 64), {"accepted", "conflict"}),
    ],
)
def test_concurrent_event_identity_arbitrates_duplicate_and_conflict(
    migrated_engine, fingerprints, expected
):
    barrier = Barrier(2, timeout=5)

    def deliver(fingerprint):
        with migrated_engine.begin() as connection:
            barrier.wait()
            inserted = connection.execute(
                insert(MonitoringEvent)
                .values(**event_values(fingerprint))
                .on_conflict_do_nothing(constraint="uq_monitoring_events_identity")
                .returning(MonitoringEvent.id)
            ).scalar_one_or_none()
            if inserted is not None:
                return "accepted"
            original = connection.execute(
                select(MonitoringEvent.payload_fingerprint).where(
                    MonitoringEvent.run_id == "simulation-1",
                    MonitoringEvent.source_id == "monitor-1",
                    MonitoringEvent.event_id == "event-1",
                )
            ).scalar_one()
            return "duplicate" if original == fingerprint else "conflict"

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert set(pool.map(deliver, fingerprints)) == expected

    with Session(migrated_engine) as session, session.begin():
        stored = session.scalars(select(MonitoringEvent)).one()
        assert stored.payload_fingerprint in fingerprints
        assert stored.occurred_at == datetime(2026, 12, 9, 10, tzinfo=UTC)
        assert stored.occurred_at.utcoffset() == stored.received_at.utcoffset() == timedelta(0)
        session.add_all(
            [
                MonitoringEvent(**event_values(run_id="simulation-2")),
                MonitoringEvent(**event_values(source_id="monitor-2")),
            ]
        )


def intake_records():
    event = MonitoringEvent(**event_values())
    incident = Incident(monitoring_event=event)
    return (
        incident,
        OutboxMessage(incident=incident),
        BusinessAuditEvent(incident=incident, event_type="INTAKE_ACCEPTED"),
    )


def test_incident_outbox_audit_relationships_and_constraints(migrated_engine):
    incident, start, audit = intake_records()
    with Session(migrated_engine) as session, session.begin():
        session.add_all(
            [
                start,
                audit,
                BusinessAuditEvent(event_type="INTAKE_REJECTED", reason_code="invalid_event"),
            ]
        )
        session.flush()
        assert incident.workflow_id == f"flowpilot-incident-{incident.id}"
        assert incident.status == "OPEN" and incident.revision == 1
        assert start.state == "PENDING" and start.attempt_count == 0
        assert audit.details == {}
        incident_id, event_id = incident.id, incident.monitoring_event_id

    invalid = [
        (Incident(monitoring_event_id=uuid4()), "fk_incidents_monitoring_event_id"),
        (Incident(monitoring_event_id=event_id), "uq_incidents_monitoring_event_id"),
        (OutboxMessage(incident_id=incident_id), "uq_outbox_messages_incident_type"),
        (OutboxMessage(incident_id=uuid4()), "fk_outbox_messages_incident_id"),
        (OutboxMessage(incident_id=uuid4(), state="DELIVERED"), "ck_outbox_messages_delivered_at"),
        (
            BusinessAuditEvent(event_type="INTAKE_ACCEPTED"),
            "ck_business_audit_events_event_type_link",
        ),
        (
            BusinessAuditEvent(event_type="INTAKE_CONFLICT", incident_id=incident_id),
            "ck_business_audit_events_reason",
        ),
        (MonitoringEvent(**event_values(fingerprint="bad")), "ck_monitoring_events_fingerprint"),
    ]
    for record, constraint in invalid:
        with pytest.raises(IntegrityError) as error:
            with Session(migrated_engine) as session, session.begin():
                session.add(record)
                session.flush()
        assert error.value.orig.diag.constraint_name == constraint


def test_atomic_rollback_leaves_no_intake_records(migrated_engine):
    _, start, audit = intake_records()
    with pytest.raises(RuntimeError, match="abort synthetic intake"):
        with Session(migrated_engine) as session, session.begin():
            session.add_all([start, audit])
            session.flush()
            raise RuntimeError("abort synthetic intake")

    with migrated_engine.connect() as connection:
        for table in Base.metadata.tables.values():
            assert connection.scalar(select(func.count()).select_from(table)) == 0
