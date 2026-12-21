"""Application-owned ORM records. Callers own transaction boundaries."""

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Computed,
    DateTime,
    ForeignKey,
    Index,
    MetaData,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    metadata = MetaData(
        naming_convention={
            "pk": "pk_%(table_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s",
            "uq": "uq_%(table_name)s_%(column_0_name)s",
            "ck": "ck_%(table_name)s_%(constraint_name)s",
            "ix": "ix_%(table_name)s_%(column_0_name)s",
        }
    )


class MonitoringEvent(Base):
    __tablename__ = "monitoring_events"
    __table_args__ = (
        UniqueConstraint("run_id", "source_id", "event_id", name="uq_monitoring_events_identity"),
        CheckConstraint(
            "btrim(run_id) <> '' AND btrim(source_id) <> '' AND btrim(event_id) <> ''",
            name="identity_nonblank",
        ),
        CheckConstraint("btrim(asset_id) <> '' AND btrim(symptom) <> ''", name="content_nonblank"),
        CheckConstraint("kind = 'APPLICATION_UNAVAILABLE'", name="kind"),
        CheckConstraint("payload_fingerprint ~ '^[0-9a-f]{64}$'", name="fingerprint"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    run_id: Mapped[str] = mapped_column(String(128))
    source_id: Mapped[str] = mapped_column(String(128))
    event_id: Mapped[str] = mapped_column(String(128))
    asset_id: Mapped[str] = mapped_column(String(128))
    kind: Mapped[str] = mapped_column(String(64))
    symptom: Mapped[str] = mapped_column(String(512))
    payload_fingerprint: Mapped[str] = mapped_column(String(64))
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class Incident(Base):
    __tablename__ = "incidents"
    __table_args__ = (
        UniqueConstraint("monitoring_event_id", name="uq_incidents_monitoring_event_id"),
        UniqueConstraint("workflow_id", name="uq_incidents_workflow_id"),
        CheckConstraint("status IN ('OPEN', 'FOLLOW_UP', 'RECOVERED')", name="status"),
        CheckConstraint("btrim(status_reason) <> ''", name="status_reason"),
        CheckConstraint("revision >= 1", name="revision"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    monitoring_event_id: Mapped[UUID] = mapped_column(ForeignKey("monitoring_events.id"))
    workflow_id: Mapped[str] = mapped_column(
        String(64), Computed("'flowpilot-incident-' || id::text", persisted=True)
    )
    status: Mapped[str] = mapped_column(String(16), server_default="OPEN")
    status_reason: Mapped[str] = mapped_column(String(64), server_default="event_accepted")
    revision: Mapped[int] = mapped_column(server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    monitoring_event: Mapped[MonitoringEvent] = relationship()


class OutboxMessage(Base):
    __tablename__ = "outbox_messages"
    __table_args__ = (
        UniqueConstraint("incident_id", "message_type", name="uq_outbox_messages_incident_type"),
        CheckConstraint("message_type = 'START_INCIDENT_WORKFLOW'", name="message_type"),
        CheckConstraint("state IN ('PENDING', 'DELIVERED', 'FAILED', 'UNRESOLVED')", name="state"),
        CheckConstraint("attempt_count >= 0", name="attempt_count"),
        CheckConstraint("(state = 'DELIVERED') = (delivered_at IS NOT NULL)", name="delivered_at"),
        CheckConstraint(
            "state NOT IN ('FAILED', 'UNRESOLVED') OR (last_error_code IS NOT NULL AND"
            " last_error_code ~ '[^[:space:]]')",
            name="failure_reason",
        ),
        CheckConstraint(
            "claim_generation >= 0 AND attempt_count <= claim_generation",
            name="claim_generation",
        ),
        CheckConstraint(
            "(claim_generation = 0) = (reconcile_by IS NULL) AND (reconcile_by IS NULL OR"
            " reconcile_by >= created_at)",
            name="reconcile_by",
        ),
        CheckConstraint(
            "lease_expires_at IS NULL OR (state = 'PENDING' AND claim_generation > 0 AND"
            " reconcile_by IS NOT NULL AND lease_expires_at <= reconcile_by AND"
            " available_at = lease_expires_at)",
            name="lease",
        ),
        CheckConstraint(
            "(NOT start_authorized OR reconcile_by IS NOT NULL) AND (state <>"
            " 'UNRESOLVED' OR start_authorized)",
            name="authorization",
        ),
        CheckConstraint(
            "(temporal_run_id IS NULL OR (start_authorized AND state <> 'FAILED')) AND"
            " (state <> 'DELIVERED' OR temporal_run_id IS NOT NULL)",
            name="run_identity",
        ),
        Index(
            "ix_outbox_messages_pending",
            "available_at",
            "id",
            postgresql_where=text("state = 'PENDING'"),
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    incident_id: Mapped[UUID] = mapped_column(ForeignKey("incidents.id"))
    message_type: Mapped[str] = mapped_column(String(32), server_default="START_INCIDENT_WORKFLOW")
    state: Mapped[str] = mapped_column(String(16), server_default="PENDING")
    attempt_count: Mapped[int] = mapped_column(server_default=text("0"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error_code: Mapped[str | None] = mapped_column(String(64))
    claim_generation: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    reconcile_by: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    start_authorized: Mapped[bool] = mapped_column(server_default=text("false"))
    temporal_run_id: Mapped[UUID | None] = mapped_column()

    incident: Mapped[Incident] = relationship()


class BusinessAuditEvent(Base):
    __tablename__ = "business_audit_events"
    __table_args__ = (
        CheckConstraint(
            "(event_type IN ('INTAKE_ACCEPTED', 'INTAKE_CONFLICT', 'OUTBOX_DELIVERED',"
            " 'OUTBOX_FAILED', 'OUTBOX_UNRESOLVED') AND incident_id IS NOT NULL) OR"
            " (event_type = 'INTAKE_REJECTED' AND incident_id IS NULL)",
            name="event_type_link",
        ),
        CheckConstraint(
            "(CASE WHEN event_type IN ('OUTBOX_FAILED', 'OUTBOX_UNRESOLVED')"
            " THEN reason_code IS NOT NULL AND reason_code ~ '[^[:space:]]'"
            " ELSE event_type IN ('INTAKE_ACCEPTED', 'OUTBOX_DELIVERED')"
            " OR (reason_code IS NOT NULL AND btrim(reason_code) <> '') END)",
            name="reason",
        ),
        CheckConstraint("jsonb_typeof(details) = 'object'", name="details_object"),
        Index("ix_business_audit_events_incident_history", "incident_id", "recorded_at", "id"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    incident_id: Mapped[UUID | None] = mapped_column(ForeignKey("incidents.id"))
    event_type: Mapped[str] = mapped_column(String(32))
    reason_code: Mapped[str | None] = mapped_column(String(64))
    details: Mapped[dict[str, object]] = mapped_column(JSONB, server_default=text("'{}'::jsonb"))
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )

    incident: Mapped[Incident | None] = relationship()
