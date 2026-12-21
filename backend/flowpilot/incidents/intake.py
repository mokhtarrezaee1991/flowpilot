"""Persist monitoring intake outcomes in caller-provided sessions."""

from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from flowpilot.incidents.monitoring_event import MonitoringEventRequest, event_fingerprint
from flowpilot.persistence.models import (
    BusinessAuditEvent,
    Incident,
    MonitoringEvent,
    OutboxMessage,
)
from flowpilot.settings import Settings

RejectionReason = Literal[
    "invalid_json",
    "invalid_event",
    "payload_too_large",
    "unsupported_content_type",
    "body_timeout",
    "client_disconnected",
]


@dataclass(frozen=True)
class RejectedEvent:
    reason: RejectionReason
    fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class IntakeResult:
    outcome: Literal["accepted", "duplicate"]
    incident_id: UUID
    workflow_id: str


def apply_intake_timeouts(session: Session, settings: Settings) -> None:
    session.execute(
        text(
            "SELECT set_config('lock_timeout', :lock, true), "
            "set_config('statement_timeout', :statement, true)"
        ),
        {
            "lock": f"{settings.intake_lock_timeout_ms}ms",
            "statement": f"{settings.intake_statement_timeout_ms}ms",
        },
    )


def record_rejection(session: Session, rejection: RejectedEvent, settings: Settings) -> None:
    with session.begin():
        apply_intake_timeouts(session, settings)
        session.add(
            BusinessAuditEvent(
                event_type="INTAKE_REJECTED",
                reason_code=rejection.reason,
                details={"fields": list(rejection.fields)} if rejection.fields else {},
            )
        )


def accept_event(
    session: Session, event: MonitoringEventRequest, settings: Settings
) -> IntakeResult | None:
    """Commit accepted intake or a conflict audit before returning the outcome."""
    fingerprint = event_fingerprint(event)
    with session.begin():
        apply_intake_timeouts(session, settings)
        event_id = session.scalar(
            insert(MonitoringEvent)
            .values(**event.model_dump(), payload_fingerprint=fingerprint)
            .on_conflict_do_nothing(constraint="uq_monitoring_events_identity")
            .returning(MonitoringEvent.id)
        )
        if event_id is not None:
            incident = Incident(monitoring_event_id=event_id)
            session.add_all(
                [
                    incident,
                    BusinessAuditEvent(incident=incident, event_type="INTAKE_ACCEPTED"),
                ]
            )
            session.flush()
            # Intake also runs against revision 0001 until the relay migration is applied.
            session.execute(
                insert(OutboxMessage.__table__).inline().values(incident_id=incident.id)
            )
            return IntakeResult("accepted", incident.id, incident.workflow_id)

        # READ COMMITTED gives this statement a fresh snapshot after the unique insert waits.
        original_fingerprint, incident_id, workflow_id = session.execute(
            select(MonitoringEvent.payload_fingerprint, Incident.id, Incident.workflow_id)
            .join(Incident, Incident.monitoring_event_id == MonitoringEvent.id)
            .where(
                MonitoringEvent.run_id == event.run_id,
                MonitoringEvent.source_id == event.source_id,
                MonitoringEvent.event_id == event.event_id,
            )
        ).one()
        if original_fingerprint == fingerprint:
            return IntakeResult("duplicate", incident_id, workflow_id)

        session.add(
            BusinessAuditEvent(
                incident_id=incident_id,
                event_type="INTAKE_CONFLICT",
                reason_code="event_identity_conflict",
            )
        )
        return None
