"""Exercise the API's actual intake transactions against disposable PostgreSQL schemas."""

import asyncio
from threading import Barrier

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import event, func, select, text
from sqlalchemy.orm import Session

from flowpilot.api.dependencies import get_db_session
from flowpilot.api.main import create_app
from flowpilot.persistence.models import (
    BusinessAuditEvent,
    Incident,
    MonitoringEvent,
    OutboxMessage,
)
from flowpilot.settings import Settings

PATH = "/v1/monitoring-events"
EVENT = {
    "runId": "simulation-test",
    "sourceId": "monitor-sim",
    "eventId": "alert-01",
    "assetId": "app-01",
    "kind": "APPLICATION_UNAVAILABLE",
    "occurredAt": "2026-12-09T12:00:00+02:00",
    "symptom": "Service unavailable",
}


@pytest_asyncio.fixture
async def api(migrated_engine, request):
    app = create_app(Settings(**getattr(request, "param", {})))

    def isolated_session():
        with Session(migrated_engine, expire_on_commit=False) as session:
            yield session

    app.dependency_overrides[get_db_session] = isolated_session
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver", trust_env=False
    ) as client:
        yield client


def counts(engine):
    with engine.connect() as connection:
        return tuple(
            connection.scalar(select(func.count()).select_from(model))
            for model in (MonitoringEvent, Incident, OutboxMessage, BusinessAuditEvent)
        )


@pytest.mark.asyncio
async def test_intake_duplicate_conflict_and_rejection(api, migrated_engine):
    accepted = await api.post(PATH, json=EVENT)
    assert accepted.status_code == 201
    assert counts(migrated_engine) == (1, 1, 1, 1)

    duplicate = await api.post(PATH, json=EVENT | {"occurredAt": "2026-12-09T10:00:00Z"})
    assert duplicate.status_code == 200
    assert duplicate.json() == accepted.json() | {"outcome": "duplicate"}
    assert counts(migrated_engine) == (1, 1, 1, 1)

    conflict = await api.post(PATH, json=EVENT | {"symptom": "private-marker"})
    assert conflict.status_code == 409
    assert counts(migrated_engine) == (1, 1, 1, 2)

    invalid = await api.post(
        PATH, content=b'{"private-marker":', headers={"content-type": "application/json"}
    )
    assert invalid.status_code == 422
    assert "private-marker" not in invalid.text and "private-marker" not in conflict.text
    assert counts(migrated_engine) == (1, 1, 1, 3)

    with Session(migrated_engine) as session:
        incident = session.scalars(select(Incident)).one()
        start = session.scalars(select(OutboxMessage)).one()
        original = session.scalars(select(MonitoringEvent)).one()
        assert str(incident.id) == accepted.json()["incidentId"]
        assert incident.workflow_id == accepted.json()["workflowId"]
        assert start.incident_id == incident.id and start.state == "PENDING"
        assert original.symptom == EVENT["symptom"]
        audit = {row.event_type: row for row in session.scalars(select(BusinessAuditEvent))}
        assert audit["INTAKE_ACCEPTED"].incident_id == incident.id
        assert audit["INTAKE_CONFLICT"].incident_id == incident.id
        assert audit["INTAKE_CONFLICT"].reason_code == "event_identity_conflict"
        assert audit["INTAKE_REJECTED"].incident_id is None
        assert audit["INTAKE_REJECTED"].reason_code == "invalid_json"
        assert all(row.details == {} for row in audit.values())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("symptom", "second_status"),
    [
        (EVENT["symptom"], 200),
        ("Conflicting symptom", 409),
    ],
)
async def test_concurrent_deliveries_share_one_durable_start(
    api, migrated_engine, symptom, second_status
):
    barrier = Barrier(2, timeout=5)

    def synchronize(_conn, _cursor, statement, _params, _context, _executemany):
        if statement.startswith("INSERT INTO monitoring_events"):
            barrier.wait()

    event.listen(migrated_engine, "before_cursor_execute", synchronize)
    try:
        async with asyncio.timeout(15):
            responses = await asyncio.gather(
                api.post(PATH, json=EVENT), api.post(PATH, json=EVENT | {"symptom": symptom})
            )
    finally:
        event.remove(migrated_engine, "before_cursor_execute", synchronize)

    assert {response.status_code for response in responses} == {201, second_status}
    assert counts(migrated_engine) == (1, 1, 1, 2 if second_status == 409 else 1)
    if second_status == 200:
        created = next(response.json() for response in responses if response.status_code == 201)
        duplicate = next(response.json() for response in responses if response.status_code == 200)
        assert duplicate == created | {"outcome": "duplicate"}


@pytest.mark.asyncio
async def test_failure_after_writes_rolls_back_full_intake(api, migrated_engine):
    writes = set()

    def fail_after_writes(_conn, _cursor, statement, _params, _context, _executemany):
        if statement.startswith("INSERT INTO "):
            writes.add(statement.split()[2])
            if len(writes) == 4:
                raise RuntimeError("private-marker injected before commit")

    event.listen(migrated_engine, "after_cursor_execute", fail_after_writes)
    try:
        response = await api.post(PATH, json=EVENT)
    finally:
        event.remove(migrated_engine, "after_cursor_execute", fail_after_writes)
    assert writes == {"monitoring_events", "incidents", "outbox_messages", "business_audit_events"}
    assert response.status_code == 500 and "private-marker" not in response.text
    assert counts(migrated_engine) == (0, 0, 0, 0)
    assert (await api.post(PATH, json=EVENT)).status_code == 201
    assert counts(migrated_engine) == (1, 1, 1, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "api", [{"intake_lock_timeout_ms": 250, "intake_statement_timeout_ms": 1000}], indirect=True
)
@pytest.mark.parametrize(("scenario", "sqlstate"), [("lock", "55P03"), ("statement", "57014")])
async def test_db_timeout_is_sanitized_and_retriable(api, migrated_engine, scenario, sqlstate):
    observed = []
    writes = set()

    def collect_error(context):
        observed.append(context.original_exception.sqlstate)

    def stall_after_writes(_conn, cursor, statement, _params, _context, _executemany):
        if statement.startswith("INSERT INTO "):
            writes.add(statement.split()[2])
            if len(writes) == 4:
                cursor.execute("SELECT pg_sleep(5)")

    event.listen(migrated_engine, "handle_error", collect_error)
    try:
        if scenario == "lock":
            with migrated_engine.begin() as blocker:
                assert blocker.scalar(text("SHOW transaction_isolation")) == "read committed"
                blocker.execute(text("LOCK TABLE monitoring_events IN SHARE MODE"))
                response = await api.post(PATH, json=EVENT)
        else:
            event.listen(migrated_engine, "after_cursor_execute", stall_after_writes)
            try:
                response = await api.post(PATH, json=EVENT)
            finally:
                event.remove(migrated_engine, "after_cursor_execute", stall_after_writes)
            assert writes == {
                "monitoring_events",
                "incidents",
                "outbox_messages",
                "business_audit_events",
            }
    finally:
        event.remove(migrated_engine, "handle_error", collect_error)

    assert observed == [sqlstate]
    assert response.status_code == 503
    assert response.json() == {
        "error": {
            "code": "intake_db_timeout",
            "message": "Database intake timed out. Retry the delivery",
        }
    }
    assert counts(migrated_engine) == (0, 0, 0, 0)
    with migrated_engine.connect() as connection:
        assert connection.scalar(text("SHOW lock_timeout")) == "0"
        assert connection.scalar(text("SHOW statement_timeout")) == "10s"
    assert (await api.post(PATH, json=EVENT)).status_code == 201
    assert counts(migrated_engine) == (1, 1, 1, 1)
