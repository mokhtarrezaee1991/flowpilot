"""Verify canonical fingerprints and the monitoring API without infrastructure."""

import asyncio
import json
from unittest.mock import MagicMock, Mock
from uuid import UUID

import httpx
import pytest
import pytest_asyncio
from pydantic import ValidationError
from sqlalchemy.orm import Session
from starlette.requests import Request

from flowpilot.api import monitoring
from flowpilot.api.dependencies import get_db_session
from flowpilot.api.main import create_app
from flowpilot.incidents.intake import IntakeResult, accept_event
from flowpilot.incidents.monitoring_event import MonitoringEventRequest, event_fingerprint
from flowpilot.persistence.models import BusinessAuditEvent, Incident, OutboxMessage
from flowpilot.settings import Settings

EVENT = {
    "runId": "manual-01",
    "sourceId": "monitor-sim",
    "eventId": "alert-01",
    "assetId": "app-01",
    "kind": "APPLICATION_UNAVAILABLE",
    "occurredAt": "2026-12-09T12:00:00+02:00",
    "symptom": "Café",
}
ID = UUID("9fb10ea0-ae72-4814-862c-086280a9ce2b")
WORKFLOW_ID = f"flowpilot-incident-{ID}"


def test_fingerprint_matches_versioned_vector_and_normalizes_wire_equivalents():
    event = MonitoringEventRequest.model_validate(EVENT)
    reordered = dict(reversed(list(EVENT.items())))
    equivalent = MonitoringEventRequest.model_validate(
        reordered | {"occurredAt": "2026-12-09T10:00:00.0Z", "symptom": "Cafe\u0301"}
    )
    expected = "174add0f50b31c031a7f37cdcbb7f26237f08eadb93efddb5e62cf715f1d31c8"
    assert event_fingerprint(event) == event_fingerprint(equivalent) == expected


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("runId", "Manual-01"),
        ("eventId", "alert-02"),
        ("symptom", "Café "),
        ("occurredAt", "2026-12-09T10:00:00.000001Z"),
    ],
)
def test_fingerprint_distinguishes_meaningful_changes(field, value):
    baseline = MonitoringEventRequest.model_validate(EVENT)
    changed = MonitoringEventRequest.model_validate(EVENT | {field: value})
    assert event_fingerprint(changed) != event_fingerprint(baseline)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("runId", "a" * 129),
        ("eventId", "alert\n"),
        ("runId", ""),
        ("sourceId", "unknown"),
        ("assetId", "app-02"),
        ("kind", "OTHER"),
        ("symptom", "　"),
        ("symptom", "a\u0000"),
        ("symptom", "\ud800"),
        ("symptom", None),
        ("symptom", "x" * 513),
        ("occurredAt", 1796810400),
        ("occurredAt", "2026-12-09T10:00:00.0000001Z"),
        ("occurredAt", "2026-12-09T10:00:00"),
        ("occurredAt", "2026-12-09T10:00:00-00:00"),
        ("occurredAt", "0001-01-01T00:00:00+01:00"),
        ("receivedAt", "2026-12-09T10:00:00Z"),
    ],
)
def test_unsupported_field_representations(field, value):
    with pytest.raises(ValidationError):
        MonitoringEventRequest.model_validate(EVENT | {field: value})


def test_missing_field_does_not_default_to_null():
    with pytest.raises(ValidationError):
        MonitoringEventRequest.model_validate({k: v for k, v in EVENT.items() if k != "symptom"})


@pytest_asyncio.fixture
async def api(monkeypatch):
    app = create_app(Settings(intake_body_timeout=0.15))
    session = Mock(spec=Session)
    app.dependency_overrides[get_db_session] = lambda: session
    accept = Mock()
    reject = Mock()
    monkeypatch.setattr(monitoring, "accept_event", accept)
    monkeypatch.setattr(monitoring, "record_rejection", reject)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver", trust_env=False
    ) as client:
        yield client, accept, reject, session


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("outcome", "status"), [("accepted", 201), ("duplicate", 200), (None, 409)]
)
async def test_response_contract_and_openapi(api, outcome, status):
    client, accept, reject, _ = api
    accept.return_value = None if outcome is None else IntakeResult(outcome, ID, WORKFLOW_ID)
    response = await client.post("/v1/monitoring-events", json=EVENT)
    assert response.status_code == status
    if outcome is None:
        assert response.json()["error"]["code"] == "event_identity_conflict"
    else:
        assert response.json() == {
            "outcome": outcome,
            "incidentId": str(ID),
            "workflowId": WORKFLOW_ID,
        }
    accept.assert_called_once()
    reject.assert_not_called()
    spec = (await client.get("/openapi.json")).json()["paths"]["/v1/monitoring-events"]["post"]
    assert set(spec["responses"]) == {"200", "201", "400", "408", "409", "422", "503"}
    assert set(spec["requestBody"]["content"]["application/json"]["schema"]["required"]) == set(
        EVENT
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "media_type", "reason"),
    [
        (b'{"private-marker":', "application/json", "invalid_json"),
        (b'{"x":1,"x":"private-marker"}', "application/json", "invalid_json"),
        (b'{"x":NaN}', "application/json", "invalid_json"),
        (b'{"x":"\xff"}', "application/json", "invalid_json"),
        (b" " * 8193, "application/json", "payload_too_large"),
        (b"private-marker", "text/plain", "unsupported_content_type"),
        (
            json.dumps(EVENT | {"private-marker": "private-marker"}),
            "application/json",
            "invalid_event",
        ),
        (json.dumps(EVENT | {"occurredAt": "private-marker"}), "application/json", "invalid_event"),
    ],
)
async def test_invalid_delivery_is_audited_without_raw_values(api, body, media_type, reason):
    client, accept, reject, session = api
    response = await client.post(
        "/v1/monitoring-events", content=body, headers={"content-type": media_type}
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == reason
    assert "private-marker" not in response.text
    reject.assert_called_once()
    assert reject.call_args.args[0] is session
    assert reject.call_args.args[1].reason == reason
    assert "private-marker" not in repr(reject.call_args.args[1])
    accept.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("delays", "status"),
    [
        ((0, 0), 201),
        ((0.02, 0.02), 201),
        ((0.09, 0.09), 408),
        ((0, 1), 408),
    ],
)
async def test_streaming_body_deadline_is_total(api, delays, status):
    client, accept, reject, _ = api
    accept.return_value = IntakeResult("accepted", ID, WORKFLOW_ID)
    encoded = json.dumps(EVENT).encode()

    async def stream():
        for delay, part in zip(delays, (encoded[:10], encoded[10:]), strict=True):
            await asyncio.sleep(delay)
            yield part

    response = await client.post(
        "/v1/monitoring-events", content=stream(), headers={"content-type": "application/json"}
    )
    assert response.status_code == status
    if status == 408:
        assert response.json()["error"]["code"] == "body_timeout"
        assert reject.call_args.args[1] == monitoring.RejectedEvent("body_timeout")
        accept.assert_not_called()
    else:
        accept.assert_called_once()
        reject.assert_not_called()


@pytest.mark.asyncio
async def test_disconnect_rejects_partial_body():
    messages = iter(
        [
            {"type": "http.request", "body": b'{"private-marker":', "more_body": True},
            {"type": "http.disconnect"},
        ]
    )

    async def receive():
        return next(messages)

    request = Request(
        {"type": "http", "headers": [(b"content-type", b"application/json")]}, receive
    )
    assert await monitoring.parse_event(request, Settings()) == monitoring.RejectedEvent(
        "client_disconnected"
    )


def test_service_flushes_new_incident_outbox_and_audit_before_commit():
    session = MagicMock(spec=Session)
    session.scalar.return_value = uuid_for_event = UUID(int=1)

    def assign_generated_values():
        incident = session.add_all.call_args.args[0][0]
        incident.id = ID
        incident.workflow_id = WORKFLOW_ID

    session.flush.side_effect = assign_generated_values
    assert accept_event(
        session, MonitoringEventRequest.model_validate(EVENT), Settings()
    ) == IntakeResult("accepted", ID, WORKFLOW_ID)
    incident, audit = session.add_all.call_args.args[0]
    assert isinstance(incident, Incident) and incident.monitoring_event_id == uuid_for_event
    statement = session.execute.call_args.args[0]
    assert statement.table is OutboxMessage.__table__
    assert statement.compile().params["incident_id"] == ID
    assert "RETURNING" not in str(statement.compile())
    assert isinstance(audit, BusinessAuditEvent) and audit.incident is incident
    session.begin.return_value.__exit__.assert_called_once_with(None, None, None)
