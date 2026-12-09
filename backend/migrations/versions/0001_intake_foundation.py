"""Create the incident intake, workflow start outbox, and business audit schema."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001_intake_foundation"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "monitoring_events",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("run_id", sa.String(length=128), nullable=False),
        sa.Column("source_id", sa.String(length=128), nullable=False),
        sa.Column("event_id", sa.String(length=128), nullable=False),
        sa.Column("asset_id", sa.String(length=128), nullable=False),
        sa.Column("kind", sa.String(length=64), nullable=False),
        sa.Column("symptom", sa.String(length=512), nullable=False),
        sa.Column("payload_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "btrim(asset_id) <> '' AND btrim(symptom) <> ''",
            name=op.f("ck_monitoring_events_content_nonblank"),
        ),
        sa.CheckConstraint(
            "btrim(run_id) <> '' AND btrim(source_id) <> '' AND btrim(event_id) <> ''",
            name=op.f("ck_monitoring_events_identity_nonblank"),
        ),
        sa.CheckConstraint(
            "kind = 'APPLICATION_UNAVAILABLE'", name=op.f("ck_monitoring_events_kind")
        ),
        sa.CheckConstraint(
            "payload_fingerprint ~ '^[0-9a-f]{64}$'", name=op.f("ck_monitoring_events_fingerprint")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_monitoring_events")),
        sa.UniqueConstraint(
            "run_id", "source_id", "event_id", name="uq_monitoring_events_identity"
        ),
    )
    op.create_table(
        "incidents",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("monitoring_event_id", sa.Uuid(), nullable=False),
        sa.Column(
            "workflow_id",
            sa.String(length=64),
            sa.Computed("'flowpilot-incident-' || id::text", persisted=True),
            nullable=False,
        ),
        sa.Column("status", sa.String(length=16), server_default="OPEN", nullable=False),
        sa.Column(
            "status_reason", sa.String(length=64), server_default="event_accepted", nullable=False
        ),
        sa.Column("revision", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("btrim(status_reason) <> ''", name=op.f("ck_incidents_status_reason")),
        sa.CheckConstraint(
            "status IN ('OPEN', 'FOLLOW_UP', 'RECOVERED')", name=op.f("ck_incidents_status")
        ),
        sa.CheckConstraint("revision >= 1", name=op.f("ck_incidents_revision")),
        sa.ForeignKeyConstraint(
            ["monitoring_event_id"],
            ["monitoring_events.id"],
            name=op.f("fk_incidents_monitoring_event_id"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_incidents")),
        sa.UniqueConstraint("monitoring_event_id", name="uq_incidents_monitoring_event_id"),
        sa.UniqueConstraint("workflow_id", name="uq_incidents_workflow_id"),
    )
    op.create_table(
        "business_audit_events",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("incident_id", sa.Uuid(), nullable=True),
        sa.Column("event_type", sa.String(length=32), nullable=False),
        sa.Column("reason_code", sa.String(length=64), nullable=True),
        sa.Column(
            "details",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "(event_type IN ('INTAKE_ACCEPTED', 'INTAKE_CONFLICT') AND incident_id IS NOT NULL)"
            " OR (event_type = 'INTAKE_REJECTED' AND incident_id IS NULL)",
            name=op.f("ck_business_audit_events_event_type_link"),
        ),
        sa.CheckConstraint(
            "event_type = 'INTAKE_ACCEPTED'"
            " OR (reason_code IS NOT NULL AND btrim(reason_code) <> '')",
            name=op.f("ck_business_audit_events_reason"),
        ),
        sa.CheckConstraint(
            "jsonb_typeof(details) = 'object'", name=op.f("ck_business_audit_events_details_object")
        ),
        sa.ForeignKeyConstraint(
            ["incident_id"], ["incidents.id"], name=op.f("fk_business_audit_events_incident_id")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_business_audit_events")),
    )
    op.create_index(
        "ix_business_audit_events_incident_history",
        "business_audit_events",
        ["incident_id", "recorded_at", "id"],
        unique=False,
    )
    op.create_table(
        "outbox_messages",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("incident_id", sa.Uuid(), nullable=False),
        sa.Column(
            "message_type",
            sa.String(length=32),
            server_default="START_INCIDENT_WORKFLOW",
            nullable=False,
        ),
        sa.Column("state", sa.String(length=16), server_default="PENDING", nullable=False),
        sa.Column("attempt_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error_code", sa.String(length=64), nullable=True),
        sa.CheckConstraint(
            "(state = 'DELIVERED') = (delivered_at IS NOT NULL)",
            name=op.f("ck_outbox_messages_delivered_at"),
        ),
        sa.CheckConstraint(
            "message_type = 'START_INCIDENT_WORKFLOW'", name=op.f("ck_outbox_messages_message_type")
        ),
        sa.CheckConstraint(
            "state <> 'FAILED' OR last_error_code IS NOT NULL",
            name=op.f("ck_outbox_messages_failure_reason"),
        ),
        sa.CheckConstraint(
            "state IN ('PENDING', 'DELIVERED', 'FAILED')", name=op.f("ck_outbox_messages_state")
        ),
        sa.CheckConstraint("attempt_count >= 0", name=op.f("ck_outbox_messages_attempt_count")),
        sa.ForeignKeyConstraint(
            ["incident_id"], ["incidents.id"], name=op.f("fk_outbox_messages_incident_id")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_outbox_messages")),
        sa.UniqueConstraint("incident_id", "message_type", name="uq_outbox_messages_incident_type"),
    )
    op.create_index(
        "ix_outbox_messages_pending",
        "outbox_messages",
        ["available_at", "id"],
        unique=False,
        postgresql_where=sa.text("state = 'PENDING'"),
    )


def downgrade() -> None:
    op.drop_table("outbox_messages")
    op.drop_table("business_audit_events")
    op.drop_table("incidents")
    op.drop_table("monitoring_events")
