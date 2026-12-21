"""Verify relay migration safety and actual PostgreSQL row constraints."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from time import sleep
from uuid import uuid4

import pytest
from alembic import command
from sqlalchemy import insert, inspect, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session

from flowpilot.incidents.intake import accept_event
from flowpilot.incidents.monitoring_event import MonitoringEventRequest
from flowpilot.persistence.models import BusinessAuditEvent, OutboxMessage
from flowpilot.settings import Settings

LEGACY = "0001_intake_foundation"
HEAD = "0002_outbox_relay_persistence"
OUTBOX = OutboxMessage.__table__


def intake(engine, event_id="alert-01"):
    event = MonitoringEventRequest.model_validate(
        {
            "runId": "simulation-test",
            "sourceId": "monitor-sim",
            "eventId": event_id,
            "assetId": "app-01",
            "kind": "APPLICATION_UNAVAILABLE",
            "occurredAt": "2026-12-09T10:00:00Z",
            "symptom": "Service unavailable",
        }
    )
    with Session(engine) as session:
        result = accept_event(session, event, Settings())
    assert result is not None and result.outcome == "accepted"
    return result.incident_id


def read_outbox(engine):
    with engine.connect() as connection:
        return [
            dict(row)
            for row in connection.execute(
                text("SELECT * FROM outbox_messages ORDER BY id")
            ).mappings()
        ]


def test_legacy_intake_and_pristine_rows_survive_round_trip(disposable_schema, run_migration):
    engine, _ = disposable_schema
    assert run_migration(disposable_schema, command.upgrade, LEGACY) == LEGACY
    incident_id = intake(engine)
    (original,) = read_outbox(engine)
    assert original["incident_id"] == incident_id and original["state"] == "PENDING"
    assert run_migration(disposable_schema, command.upgrade, "head") == HEAD
    assert run_migration(disposable_schema, command.upgrade, "head") == HEAD
    assert read_outbox(engine) == [
        original
        | dict(
            claim_generation=0,
            lease_expires_at=None,
            reconcile_by=None,
            start_authorized=False,
            temporal_run_id=None,
        )
    ]
    assert run_migration(disposable_schema, command.check) == HEAD
    assert run_migration(disposable_schema, command.downgrade, LEGACY) == LEGACY
    assert read_outbox(engine) == [original]
    assert intake(engine, "alert-02") != incident_id
    assert run_migration(disposable_schema, command.upgrade, "head") == HEAD
    assert len(read_outbox(engine)) == 2
    assert run_migration(disposable_schema, command.check) == HEAD


@pytest.mark.parametrize(
    "changes",
    [
        {"attempt_count": 1},
        {"state": "DELIVERED", "delivered_at": text("created_at")},
        {"state": "FAILED", "last_error_code": "legacy_failure"},
        {"last_error_code": "legacy_error"},
    ],
)
def test_upgrade_refuses_unsafe_legacy_rows(disposable_schema, run_migration, changes):
    engine, _ = disposable_schema
    assert run_migration(disposable_schema, command.upgrade, LEGACY) == LEGACY
    intake(engine)
    with engine.begin() as connection:
        connection.execute(update(OUTBOX).values(**changes))
    before = read_outbox(engine)
    with pytest.raises(RuntimeError, match="non-pristine legacy"):
        run_migration(disposable_schema, command.upgrade, "head")
    assert read_outbox(engine) == before
    with engine.connect() as connection:
        assert connection.scalar(text("SELECT version_num FROM alembic_version")) == LEGACY


def schema_snapshot(engine):
    with engine.connect() as connection:
        inspector = inspect(connection)
        snapshot = {}
        for table in sorted(inspector.get_table_names()):
            snapshot[table] = (
                [column | {"type": str(column["type"])} for column in inspector.get_columns(table)],
                inspector.get_check_constraints(table),
                inspector.get_indexes(table),
                inspector.get_pk_constraint(table),
                inspector.get_foreign_keys(table),
                inspector.get_unique_constraints(table),
                connection.execute(
                    text(
                        f"SELECT to_jsonb(record_data)::text FROM {table} AS record_data ORDER BY 1"
                    )
                )
                .scalars()
                .all(),
            )
        return snapshot


@pytest.mark.parametrize(
    ("operation", "source", "target"),
    [(command.upgrade, LEGACY, HEAD), (command.downgrade, HEAD, LEGACY)],
)
@pytest.mark.parametrize("blocked_table", ["business_audit_events", "outbox_messages"])
def test_migration_lock_timeout_is_atomic(
    disposable_schema, run_migration, operation, source, target, blocked_table
):
    engine, schema = disposable_schema
    assert run_migration(disposable_schema, command.upgrade, source) == source
    intake(engine)
    before = schema_snapshot(engine)
    pending_locks = text("""
        SELECT rel.relname, held.granted
        FROM pg_locks AS held
        JOIN pg_class AS rel ON rel.oid = held.relation
        JOIN pg_namespace AS ns ON ns.oid = rel.relnamespace
        WHERE ns.nspname = :schema AND held.mode = 'AccessExclusiveLock'
          AND rel.relname IN ('business_audit_events', 'outbox_messages')
    """)
    expected = {(blocked_table, False)}
    if blocked_table == "outbox_messages":
        expected.add(("business_audit_events", True))

    with engine.begin() as writer, ThreadPoolExecutor(max_workers=1) as pool:
        writer.exec_driver_sql(f"LOCK TABLE {blocked_table} IN ROW EXCLUSIVE MODE")
        migration = pool.submit(run_migration, disposable_schema, operation, target)
        with engine.connect() as observer:
            while not migration.done():
                if set(observer.execute(pending_locks, {"schema": schema})) == expected:
                    break
                sleep(0.01)
            else:
                pytest.fail(f"Migration did not wait for {blocked_table} in intake lock order")
        with pytest.raises(DBAPIError) as error:
            migration.result(timeout=5)
        assert error.value.orig.sqlstate == "55P03"
    assert schema_snapshot(engine) == before
    assert run_migration(disposable_schema, operation, target) == target
    assert len(read_outbox(engine)) == 1


@pytest.fixture
def relay_row(migrated_engine):
    incident_id = intake(migrated_engine)
    (row,) = read_outbox(migrated_engine)
    lease = row["created_at"] + timedelta(seconds=10)
    cutoff = lease + timedelta(seconds=50)
    return incident_id, lease, cutoff


@pytest.mark.parametrize(
    ("case", "constraint"),
    [
        ("attempt_without_claim", "claim_generation"),
        ("missing_cutoff", "reconcile_by"),
        ("cutoff_without_claim", "reconcile_by"),
        ("cutoff_before_creation", "reconcile_by"),
        ("lease_after_cutoff", "lease"),
        ("lease_mismatches_availability", "lease"),
        ("terminal_lease", "lease"),
        ("authorization_without_cutoff", "authorization"),
        ("unresolved_without_authorization", "authorization"),
        ("unresolved_without_reason", "failure_reason"),
        ("run_without_authorization", "run_identity"),
        ("delivered_without_run", "run_identity"),
        ("failed_with_run", "run_identity"),
        ("pending_with_delivery_timestamp", "delivered_at"),
        ("delivered_without_timestamp", "delivered_at"),
        ("delivered_without_authorization", "run_identity"),
        ("failed_without_reason", "failure_reason"),
    ],
)
def test_invalid_relay_row_is_rejected(migrated_engine, relay_row, case, constraint):
    _, lease, cutoff = relay_row
    claim = {"claim_generation": 1, "reconcile_by": cutoff}
    authorized = claim | {"start_authorized": True}
    cases = {
        "attempt_without_claim": {"attempt_count": 1},
        "missing_cutoff": {"claim_generation": 1},
        "cutoff_without_claim": {"reconcile_by": cutoff},
        "cutoff_before_creation": claim
        | {"reconcile_by": text("created_at - interval '1 second'")},
        "lease_after_cutoff": claim | {"lease_expires_at": cutoff + timedelta(seconds=1)},
        "lease_mismatches_availability": claim | {"lease_expires_at": lease},
        "terminal_lease": claim
        | {
            "state": "FAILED",
            "last_error_code": "failed",
            "lease_expires_at": lease,
            "available_at": lease,
        },
        "authorization_without_cutoff": {"start_authorized": True},
        "unresolved_without_authorization": claim
        | {
            "state": "UNRESOLVED",
            "last_error_code": "timeout",
        },
        "unresolved_without_reason": authorized | {"state": "UNRESOLVED", "last_error_code": " "},
        "run_without_authorization": claim | {"temporal_run_id": uuid4()},
        "delivered_without_run": authorized | {"state": "DELIVERED", "delivered_at": lease},
        "failed_with_run": authorized
        | {
            "state": "FAILED",
            "last_error_code": "failed",
            "temporal_run_id": uuid4(),
        },
        "pending_with_delivery_timestamp": {"delivered_at": lease},
        "delivered_without_timestamp": authorized
        | {
            "state": "DELIVERED",
            "temporal_run_id": uuid4(),
        },
        "delivered_without_authorization": claim
        | {
            "state": "DELIVERED",
            "delivered_at": lease,
            "temporal_run_id": uuid4(),
        },
        "failed_without_reason": claim | {"state": "FAILED"},
    }
    with pytest.raises(IntegrityError) as error, migrated_engine.begin() as connection:
        connection.execute(update(OUTBOX).values(**cases[case]))
    assert error.value.orig.diag.constraint_name == f"ck_outbox_messages_{constraint}"
    assert read_outbox(migrated_engine)[0]["claim_generation"] == 0


@pytest.mark.parametrize("state", ["PENDING", "DELIVERED", "FAILED", "UNRESOLVED", "AUDIT_ONLY"])
def test_downgrade_preserves_relay_evidence(disposable_schema, run_migration, relay_row, state):
    engine, _ = disposable_schema
    incident_id, lease, cutoff = relay_row
    values = {"claim_generation": 1, "reconcile_by": cutoff}
    transitions = {
        "PENDING": {"lease_expires_at": lease, "available_at": lease},
        "DELIVERED": {"delivered_at": lease, "start_authorized": True, "temporal_run_id": uuid4()},
        "FAILED": {"last_error_code": "preflight_failure"},
        "UNRESOLVED": {"start_authorized": True, "last_error_code": "timeout"},
    }
    with engine.begin() as connection:
        if state == "AUDIT_ONLY":
            connection.execute(
                insert(BusinessAuditEvent).values(
                    incident_id=incident_id,
                    event_type="OUTBOX_DELIVERED",
                )
            )
        else:
            connection.execute(update(OUTBOX).values(**values, state=state, **transitions[state]))
    before = read_outbox(engine)
    with pytest.raises(RuntimeError, match="discard relay evidence"):
        run_migration(disposable_schema, command.downgrade, LEGACY)
    assert read_outbox(engine) == before
    assert run_migration(disposable_schema, command.check) == HEAD


@pytest.mark.parametrize("column", ["claim_generation", "start_authorized"])
def test_relay_defaults_do_not_accept_explicit_null(migrated_engine, relay_row, column):
    incident_id, _, _ = relay_row
    with pytest.raises(IntegrityError) as error, migrated_engine.begin() as connection:
        connection.execute(insert(OUTBOX).values(incident_id=incident_id, **{column: None}))
    assert error.value.orig.sqlstate == "23502"
    assert error.value.orig.diag.column_name == column


@pytest.mark.parametrize("reason", [None, "", " ", "\t", "\n", " \t\r\n "])
@pytest.mark.parametrize("state", ["FAILED", "UNRESOLVED"])
def test_terminal_outbox_and_audit_reject_blank_reason(migrated_engine, relay_row, reason, state):
    incident_id, _, cutoff = relay_row
    with pytest.raises(IntegrityError) as error, migrated_engine.begin() as connection:
        connection.execute(
            update(OUTBOX).values(
                state=state,
                claim_generation=1,
                reconcile_by=cutoff,
                start_authorized=state == "UNRESOLVED",
                last_error_code=reason,
            )
        )
    assert error.value.orig.diag.constraint_name == "ck_outbox_messages_failure_reason"
    with pytest.raises(IntegrityError) as error, migrated_engine.begin() as connection:
        connection.execute(
            insert(BusinessAuditEvent).values(
                incident_id=incident_id,
                event_type=f"OUTBOX_{state}",
                reason_code=reason,
            )
        )
    assert error.value.orig.diag.constraint_name == "ck_business_audit_events_reason"


def test_unresolved_retains_candidate_and_accepts_nonblank_reason(migrated_engine, relay_row):
    incident_id, _, cutoff = relay_row
    run_id = uuid4()
    reason = " \thistory_timeout\n"
    with migrated_engine.begin() as connection:
        connection.execute(
            update(OUTBOX).values(
                state="UNRESOLVED",
                claim_generation=1,
                reconcile_by=cutoff,
                start_authorized=True,
                temporal_run_id=run_id,
                last_error_code=reason,
            )
        )
        connection.execute(
            insert(BusinessAuditEvent).values(
                incident_id=incident_id,
                event_type="OUTBOX_UNRESOLVED",
                reason_code=reason,
            )
        )
    (row,) = read_outbox(migrated_engine)
    assert (row["state"], row["temporal_run_id"], row["last_error_code"]) == (
        "UNRESOLVED",
        run_id,
        reason,
    )
    assert row["delivered_at"] is None and row["lease_expires_at"] is None


def test_intake_audit_keeps_legacy_reason_semantics(migrated_engine):
    with migrated_engine.begin() as connection:
        connection.execute(
            insert(BusinessAuditEvent).values(
                event_type="INTAKE_REJECTED",
                reason_code="\t",
            )
        )


@pytest.mark.parametrize("outcome", ["DELIVERED", "FAILED", "UNRESOLVED"])
def test_relay_audits_require_incident_and_failure_reason(migrated_engine, relay_row, outcome):
    incident_id, _, _ = relay_row
    statement = insert(BusinessAuditEvent).values(event_type=f"OUTBOX_{outcome}")
    with pytest.raises(IntegrityError) as error, migrated_engine.begin() as connection:
        connection.execute(statement.values(reason_code="test"))
    assert error.value.orig.diag.constraint_name == "ck_business_audit_events_event_type_link"
    if outcome != "DELIVERED":
        with pytest.raises(IntegrityError) as error, migrated_engine.begin() as connection:
            connection.execute(statement.values(incident_id=incident_id))
        assert error.value.orig.diag.constraint_name == "ck_business_audit_events_reason"
    with migrated_engine.begin() as connection:
        connection.execute(statement.values(incident_id=incident_id, reason_code="test"))
        assert (
            connection.scalar(
                select(BusinessAuditEvent.event_type).where(
                    BusinessAuditEvent.event_type == f"OUTBOX_{outcome}"
                )
            )
            == f"OUTBOX_{outcome}"
        )
