from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import InboundEvent, Lead, OutboxEvent, Tenant


async def process_legacy_lead_forward(
    session: AsyncSession,
    tenant_id: UUID,
    raw_payload: dict[str, Any],
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Compatibility adapter that persists a lead and durable qualification intent.

    The historical function name is retained for existing callers. CRM delivery is
    deliberately performed by the outbox worker, never in the request transaction.
    """
    external_lead_id = str(raw_payload.get("external_lead_id", "")).strip()
    email = str(raw_payload.get("email", "")).strip()
    if not external_lead_id or not email:
        raise ValueError("Payload must include external_lead_id and email")

    tenant_exists = await session.scalar(
        select(Tenant.id).where(Tenant.id == tenant_id)
    )
    if tenant_exists is None:
        raise ValueError("Unknown tenant")

    correlation_id = correlation_id or "unknown"
    idempotency_key = idempotency_key or external_lead_id
    statement = (
        insert(Lead)
        .values(
            tenant_id=tenant_id,
            external_lead_id=external_lead_id,
            name=str(raw_payload.get("name", "")).strip(),
            company=str(raw_payload.get("company", "")).strip(),
            email=email,
            message=str(raw_payload.get("message", "")).strip(),
            source_metadata=raw_payload.get("source_metadata", {}),
            status="INGESTED",
        )
        .on_conflict_do_nothing(constraint="uq_lead_external")
        .returning(Lead.id)
    )
    lead_id = await session.scalar(statement)
    created = lead_id is not None
    if lead_id is None:
        lead = await session.scalar(
            select(Lead).where(
                Lead.tenant_id == tenant_id,
                Lead.external_lead_id == external_lead_id,
            )
        )
        if lead is None:
            raise RuntimeError("Lead conflict occurred but the existing lead was not found")
        lead_id = lead.id

    if created:
        session.add(
            InboundEvent(
                tenant_id=tenant_id,
                lead_id=lead_id,
                idempotency_key=idempotency_key,
                correlation_id=correlation_id,
                raw_payload=raw_payload,
            )
        )
        session.add(
            OutboxEvent(
                tenant_id=tenant_id,
                lead_id=lead_id,
                event_type="QUALIFY",
                status="PENDING",
                correlation_id=correlation_id,
            )
        )

    await session.flush()
    return {
        "lead_id": str(lead_id),
        "external_lead_id": external_lead_id,
        "created": created,
        "forwarded": False,
        "crm_response": None,
    }
