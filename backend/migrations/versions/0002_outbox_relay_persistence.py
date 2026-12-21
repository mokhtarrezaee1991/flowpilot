"""Persist outbox relay claims and delivery evidence."""

import sqlalchemy as sa
from alembic import op

revision = "0002_outbox_relay_persistence"
down_revision = "0001_intake_foundation"
branch_labels = None
depends_on = None

OUTBOX = "outbox_messages"
AUDIT = "business_audit_events"
LEGACY_OUTBOX = {
    "state": "state IN ('PENDING', 'DELIVERED', 'FAILED')",
    "failure_reason": "state <> 'FAILED' OR last_error_code IS NOT NULL",
}
RELAY_OUTBOX = {
    "state": "state IN ('PENDING', 'DELIVERED', 'FAILED', 'UNRESOLVED')",
    "failure_reason": (
        "state NOT IN ('FAILED', 'UNRESOLVED') OR (last_error_code IS NOT NULL AND"
        " last_error_code ~ '[^[:space:]]')"
    ),
    "claim_generation": "claim_generation >= 0 AND attempt_count <= claim_generation",
    "reconcile_by": (
        "(claim_generation = 0) = (reconcile_by IS NULL) AND (reconcile_by IS NULL OR"
        " reconcile_by >= created_at)"
    ),
    "lease": (
        "lease_expires_at IS NULL OR (state = 'PENDING' AND claim_generation > 0 AND"
        " reconcile_by IS NOT NULL AND lease_expires_at <= reconcile_by AND"
        " available_at = lease_expires_at)"
    ),
    "authorization": (
        "(NOT start_authorized OR reconcile_by IS NOT NULL) AND (state <>"
        " 'UNRESOLVED' OR start_authorized)"
    ),
    "run_identity": (
        "(temporal_run_id IS NULL OR (start_authorized AND state <> 'FAILED')) AND"
        " (state <> 'DELIVERED' OR temporal_run_id IS NOT NULL)"
    ),
}
LEGACY_AUDIT = {
    "event_type_link": (
        "(event_type IN ('INTAKE_ACCEPTED', 'INTAKE_CONFLICT') AND incident_id IS NOT NULL)"
        " OR (event_type = 'INTAKE_REJECTED' AND incident_id IS NULL)"
    ),
    "reason": (
        "event_type = 'INTAKE_ACCEPTED' OR (reason_code IS NOT NULL AND btrim(reason_code) <> '')"
    ),
}
RELAY_AUDIT = {
    "event_type_link": (
        "(event_type IN ('INTAKE_ACCEPTED', 'INTAKE_CONFLICT', 'OUTBOX_DELIVERED',"
        " 'OUTBOX_FAILED', 'OUTBOX_UNRESOLVED') AND incident_id IS NOT NULL) OR"
        " (event_type = 'INTAKE_REJECTED' AND incident_id IS NULL)"
    ),
    "reason": (
        "(CASE WHEN event_type IN ('OUTBOX_FAILED', 'OUTBOX_UNRESOLVED')"
        " THEN reason_code IS NOT NULL AND reason_code ~ '[^[:space:]]'"
        " ELSE event_type IN ('INTAKE_ACCEPTED', 'OUTBOX_DELIVERED')"
        " OR (reason_code IS NOT NULL AND btrim(reason_code) <> '') END)"
    ),
}


def replace_checks(table: str, old: dict[str, str], new: dict[str, str]) -> None:
    for name in old:
        op.drop_constraint(op.f(f"ck_{table}_{name}"), table, type_="check")
    for name, expression in new.items():
        op.create_check_constraint(op.f(f"ck_{table}_{name}"), table, expression)


def lock_relay_tables(connection: sa.Connection) -> None:
    # Intake writes the audit before the outbox. Hold both locks through revision commit.
    connection.exec_driver_sql("SET LOCAL lock_timeout = '2s'")
    connection.exec_driver_sql(
        "LOCK TABLE business_audit_events, outbox_messages IN ACCESS EXCLUSIVE MODE"
    )


def upgrade() -> None:
    connection = op.get_bind()
    lock_relay_tables(connection)
    unsafe = connection.scalar(
        sa.text("""
        SELECT EXISTS (
            SELECT 1 FROM outbox_messages
            WHERE state <> 'PENDING' OR attempt_count <> 0
               OR delivered_at IS NOT NULL OR last_error_code IS NOT NULL
        )
    """)
    )
    if unsafe:
        raise RuntimeError("Outbox upgrade requires reconciliation of non-pristine legacy rows")

    op.add_column(
        OUTBOX,
        sa.Column("claim_generation", sa.BigInteger(), nullable=False, server_default=sa.text("0")),
    )
    op.add_column(OUTBOX, sa.Column("lease_expires_at", sa.DateTime(timezone=True)))
    op.add_column(OUTBOX, sa.Column("reconcile_by", sa.DateTime(timezone=True)))
    op.add_column(
        OUTBOX,
        sa.Column("start_authorized", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column(OUTBOX, sa.Column("temporal_run_id", sa.Uuid()))
    replace_checks(OUTBOX, LEGACY_OUTBOX, RELAY_OUTBOX)
    replace_checks(AUDIT, LEGACY_AUDIT, RELAY_AUDIT)


def downgrade() -> None:
    connection = op.get_bind()
    lock_relay_tables(connection)
    unsafe = connection.scalar(
        sa.text("""
        SELECT EXISTS (
            SELECT 1 FROM outbox_messages
            WHERE state <> 'PENDING' OR attempt_count <> 0
               OR delivered_at IS NOT NULL OR last_error_code IS NOT NULL
               OR claim_generation <> 0 OR lease_expires_at IS NOT NULL
               OR reconcile_by IS NOT NULL OR start_authorized OR temporal_run_id IS NOT NULL
        ) OR EXISTS (
            SELECT 1 FROM business_audit_events
            WHERE event_type IN ('OUTBOX_DELIVERED', 'OUTBOX_FAILED', 'OUTBOX_UNRESOLVED')
        )
    """)
    )
    if unsafe:
        raise RuntimeError("Outbox downgrade refused because it would discard relay evidence")

    replace_checks(AUDIT, RELAY_AUDIT, LEGACY_AUDIT)
    replace_checks(OUTBOX, RELAY_OUTBOX, LEGACY_OUTBOX)
    for column in (
        "temporal_run_id",
        "start_authorized",
        "reconcile_by",
        "lease_expires_at",
        "claim_generation",
    ):
        op.drop_column(OUTBOX, column)
