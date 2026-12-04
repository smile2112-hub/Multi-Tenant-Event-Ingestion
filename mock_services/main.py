import asyncio
import random
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

app = FastAPI(title="Imperion Mock External Services", version="0.1.0")

_llm_request_counter = 0
_llm_transient_attempts: dict[str, int] = {}
_crm_delivery_attempts: dict[str, int] = {}
_crm_success_records: dict[str, str] = {}
_crm_total_attempts = 0
_crm_duplicate_conflicts = 0
_crm_accepted_deliveries = 0


class QualifyRequest(BaseModel):
    """Lead fields accepted by the deterministic LLM test double."""

    lead_id: str | int
    name: str
    company: str
    email: str
    message: str
    source_metadata: dict[str, Any] = Field(default_factory=dict)
    correction: str | None = None


@app.post("/mock-llm/qualify")
async def mock_llm_qualify(payload: QualifyRequest) -> Response:
    """Return a stable qualification, or malformed output for correction tests."""
    global _llm_request_counter
    _llm_request_counter += 1

    if "TRIGGER_TRANSIENT_LLM" in payload.message:
        attempt = _llm_transient_attempts.get(payload.lead_id, 0) + 1
        _llm_transient_attempts[payload.lead_id] = attempt
        if attempt <= 2:
            return JSONResponse(
                status_code=503,
                content={"error": "synthetic temporary LLM outage"},
            )

    if "TRIGGER_PERSISTENT_MALFORMED_JSON" in payload.message or (
        "TRIGGER_MALFORMED_JSON" in payload.message and payload.correction is None
    ):
        return Response(
            content='{"score": 82, "tier": "HOT", "intent_category": "enterprise',
            media_type="application/json",
            status_code=200,
        )

    return JSONResponse(
        status_code=200,
        content={
            "score": 85,
            "tier": "HOT",
            "intent_category": "high_intent_demo",
            "reasoning": "Decision maker requesting immediate pricing and onboarding.",
        },
    )


@app.post("/mock-crm/leads")
async def mock_crm_leads(
    payload: dict[str, Any],
    x_delivery_id: str | None = Header(default=None, alias="X-Delivery-ID"),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
) -> JSONResponse:
    """Simulate CRM outages and idempotent acknowledgements by delivery ID."""
    global _crm_total_attempts, _crm_duplicate_conflicts, _crm_accepted_deliveries

    if not x_delivery_id:
        raise HTTPException(status_code=400, detail="X-Delivery-ID header is required")
    if not x_correlation_id:
        raise HTTPException(status_code=400, detail="X-Correlation-ID header is required")

    if random.random() < 0.2:
        await asyncio.sleep(random.uniform(0.1, 0.35))

    _crm_total_attempts += 1
    attempt = _crm_delivery_attempts.get(x_delivery_id, 0) + 1
    _crm_delivery_attempts[x_delivery_id] = attempt

    if x_delivery_id in _crm_success_records:
        return JSONResponse(
            status_code=200,
            content={
                "status": "already_synced",
                "crm_record_id": _crm_success_records[x_delivery_id],
            },
        )

    if attempt <= 2:
        return JSONResponse(
            status_code=503,
            content={
                "error": "service_unavailable",
                "attempt": attempt,
                "delivery_id": x_delivery_id,
            },
        )

    if attempt == 3:
        record_id = f"crm_{uuid4().hex[:12]}"
        _crm_success_records[x_delivery_id] = record_id
        _crm_accepted_deliveries += 1
        return JSONResponse(
            status_code=200,
            content={
                "status": "synced",
                "crm_record_id": record_id,
            },
        )

    _crm_duplicate_conflicts += 1
    return JSONResponse(
        status_code=409,
        content={"error": "duplicate_delivery_detected"},
    )


@app.get("/mock-crm/stats")
async def mock_crm_stats() -> dict[str, int]:
    """Expose synthetic CRM counters for integration assertions."""
    return {
        "total_attempts": _crm_total_attempts,
        "duplicate_conflicts": _crm_duplicate_conflicts,
        "accepted_deliveries": _crm_accepted_deliveries,
    }


@app.get("/mock-llm/stats")
async def mock_llm_stats() -> dict[str, int]:
    """Expose the synthetic LLM call count for integration assertions."""
    return {"calls": _llm_request_counter}
