"""Create tenant-owned lead, qualification, inbound and outbox tables with RLS."""

import hashlib
from uuid import UUID

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from app.config import settings

revision = "0001_initial_schema_rls"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Create tenant-owned tables, RLS policies, grants, and local tenant seeds."""
    op.create_table(
        "tenants",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("slug", sa.String(100), nullable=False, unique=True),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("webhook_secret", sa.String(255), nullable=False),
        sa.Column("api_key_hash", sa.String(64), nullable=False),
        sa.Column("crm_webhook_url", sa.String(500), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
    )
    op.create_table(
        "leads",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("external_lead_id", sa.String(255), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("company", sa.String(255), nullable=False),
        sa.Column("email", sa.String(255), nullable=False),
        sa.Column("message", sa.Text(), nullable=False),
        sa.Column("source_metadata", postgresql.JSONB(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.UniqueConstraint("tenant_id", "external_lead_id", name="uq_lead_external"),
        sa.UniqueConstraint("tenant_id", "id", name="uq_lead_tenant_id"),
    )
    op.create_table(
        "inbound_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("lead_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(255), nullable=False),
        sa.Column("correlation_id", sa.String(128), nullable=False),
        sa.Column("raw_payload", postgresql.JSONB(), nullable=False),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id", "lead_id"],
            ["leads.tenant_id", "leads.id"],
            name="fk_inbound_lead_tenant",
            ondelete="CASCADE",
        ),
    )
    op.create_table(
        "qualification_results",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("lead_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("score", sa.Integer(), nullable=False),
        sa.Column("tier", sa.String(8), nullable=False),
        sa.Column("intent_category", sa.String(255), nullable=False),
        sa.Column("reasoning", sa.String(250), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.UniqueConstraint("tenant_id", "lead_id", name="uq_qualification_lead"),
        sa.CheckConstraint("score >= 0 AND score <= 100", name="ck_qualification_score"),
        sa.CheckConstraint("tier IN ('HOT', 'WARM', 'COLD')", name="ck_qualification_tier"),
        sa.ForeignKeyConstraint(
            ["tenant_id", "lead_id"],
            ["leads.tenant_id", "leads.id"],
            name="fk_qualification_lead_tenant",
            ondelete="CASCADE",
        ),
    )
    op.create_table(
        "outbox_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("lead_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(32), nullable=False),
        sa.Column("delivery_id", sa.String(64), unique=True),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("correlation_id", sa.String(128), nullable=False),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("locked_at", sa.DateTime(timezone=True)),
        sa.Column("last_error", sa.Text()),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.UniqueConstraint("tenant_id", "lead_id", "event_type", name="uq_outbox_lead_type"),
        sa.ForeignKeyConstraint(
            ["tenant_id", "lead_id"],
            ["leads.tenant_id", "leads.id"],
            name="fk_outbox_lead_tenant",
            ondelete="CASCADE",
        ),
    )
    op.create_index("ix_outbox_status_available", "outbox_events", ["status", "available_at"])

    for table in ("leads", "inbound_events", "qualification_results", "outbox_events"):
        op.execute(sa.text(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
        op.execute(sa.text(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY"))
        op.execute(
            sa.text(
                f"CREATE POLICY tenant_isolation ON {table} "
                "USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid) "
                "WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)"
            )
        )

    bind = op.get_bind()
    preparer = bind.dialect.identifier_preparer
    app_role = preparer.quote(settings.APP_DB_USER.get_secret_value())
    database_name = preparer.quote(settings.POSTGRES_DB)
    op.execute(sa.text(f"GRANT CONNECT ON DATABASE {database_name} TO {app_role}"))
    op.execute(sa.text(f"GRANT USAGE ON SCHEMA public TO {app_role}"))
    op.execute(sa.text(f"GRANT SELECT ON tenants TO {app_role}"))
    op.execute(
        sa.text(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON leads, inbound_events, "
            f"qualification_results, outbox_events TO {app_role}"
        )
    )

    tenant_table = sa.table(
        "tenants",
        sa.column("id", postgresql.UUID(as_uuid=True)),
        sa.column("slug", sa.String),
        sa.column("name", sa.String),
        sa.column("webhook_secret", sa.String),
        sa.column("api_key_hash", sa.String),
        sa.column("crm_webhook_url", sa.String),
    )
    op.bulk_insert(
        tenant_table,
        [
            {
                "id": UUID("11111111-1111-4111-8111-111111111111"),
                "slug": settings.TENANT_A_SLUG,
                "name": "Local Tenant A",
                "webhook_secret": settings.TENANT_A_WEBHOOK_SECRET.get_secret_value(),
                "api_key_hash": hashlib.sha256(
                    settings.TENANT_A_API_KEY.get_secret_value().encode()
                ).hexdigest(),
                "crm_webhook_url": settings.MOCK_CRM_URL,
            },
            {
                "id": UUID("22222222-2222-4222-8222-222222222222"),
                "slug": settings.TENANT_B_SLUG,
                "name": "Local Tenant B",
                "webhook_secret": settings.TENANT_B_WEBHOOK_SECRET.get_secret_value(),
                "api_key_hash": hashlib.sha256(
                    settings.TENANT_B_API_KEY.get_secret_value().encode()
                ).hexdigest(),
                "crm_webhook_url": settings.MOCK_CRM_URL,
            },
        ],
    )


def downgrade() -> None:
    """Revoke runtime grants and remove objects created by this migration."""
    bind = op.get_bind()
    preparer = bind.dialect.identifier_preparer
    app_role = preparer.quote(settings.APP_DB_USER.get_secret_value())
    database_name = preparer.quote(settings.POSTGRES_DB)
    op.execute(
        sa.text(
            "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM "
            f"{app_role}"
        )
    )
    op.execute(sa.text(f"REVOKE ALL PRIVILEGES ON SCHEMA public FROM {app_role}"))
    op.execute(sa.text(f"REVOKE CONNECT ON DATABASE {database_name} FROM {app_role}"))
    for table in ("outbox_events", "qualification_results", "inbound_events", "leads"):
        op.drop_table(table)
    op.drop_table("tenants")
