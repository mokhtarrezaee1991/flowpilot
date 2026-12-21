"""Verify the relay schema contract without a database."""

from pathlib import Path

from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import BigInteger, Boolean, DateTime, Uuid
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex, CreateTable

from flowpilot.persistence.models import BusinessAuditEvent, OutboxMessage


def test_relay_column_types_defaults_and_pending_index():
    table = OutboxMessage.__table__
    assert isinstance(table.c.claim_generation.type, BigInteger)
    assert isinstance(table.c.start_authorized.type, Boolean)
    assert isinstance(table.c.temporal_run_id.type, Uuid) and table.c.temporal_run_id.nullable
    for column in (table.c.lease_expires_at, table.c.reconcile_by):
        assert isinstance(column.type, DateTime) and column.type.timezone and column.nullable

    dialect = postgresql.dialect()
    ddl = str(CreateTable(table).compile(dialect=dialect))
    assert "claim_generation BIGINT DEFAULT 0 NOT NULL" in ddl
    assert "start_authorized BOOLEAN DEFAULT false NOT NULL" in ddl
    assert "UNRESOLVED" in ddl
    (index,) = table.indexes
    assert str(CreateIndex(index).compile(dialect=dialect)) == (
        "CREATE INDEX ix_outbox_messages_pending ON outbox_messages "
        "(available_at, id) WHERE state = 'PENDING'"
    )


def test_relay_audits_and_rule_names_are_present_in_metadata():
    checks = {constraint.name for constraint in OutboxMessage.__table__.constraints}
    for suffix in ("lease", "authorization", "reconcile_by", "run_identity", "claim_generation"):
        assert f"ck_outbox_messages_{suffix}" in checks
    ddl = str(CreateTable(BusinessAuditEvent.__table__).compile(dialect=postgresql.dialect()))
    for event_type in ("OUTBOX_DELIVERED", "OUTBOX_FAILED", "OUTBOX_UNRESOLVED"):
        assert event_type in ddl


def test_relay_revision_has_the_intake_revision_as_its_parent():
    ini = Path(__file__).resolve().parents[1] / "alembic.ini"
    scripts = ScriptDirectory.from_config(Config(str(ini)))
    head = scripts.get_current_head()
    assert head == "0002_outbox_relay_persistence"
    assert scripts.get_revision(head).down_revision == "0001_intake_foundation"
