from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class LeadPayload(BaseModel):
    """Validate webhook lead fields while retaining provider-specific extras."""

    model_config = ConfigDict(extra="allow")

    external_lead_id: str = Field(min_length=1, max_length=255)
    name: str = Field(min_length=1, max_length=255)
    company: str = Field(default="", max_length=255)
    email: str = Field(min_length=3, max_length=255)
    message: str = Field(default="", max_length=10000)
    source_metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("external_lead_id", "name", "email")
    @classmethod
    def reject_blank_required_fields(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("Field must not be blank")
        return value


class QualificationOutput(BaseModel):
    """Strict LLM response contract persisted and sent to the CRM."""

    model_config = ConfigDict(strict=True)

    score: int = Field(ge=0, le=100)
    tier: Literal["HOT", "WARM", "COLD"]
    intent_category: str = Field(min_length=1, max_length=255)
    reasoning: str = Field(max_length=250)

    @field_validator("intent_category")
    @classmethod
    def reject_blank_intent(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("Intent category must not be blank")
        return value


class LeadResponse(BaseModel):
    """Public lead representation returned by tenant-scoped endpoints."""

    id: UUID
    external_lead_id: str
    name: str
    company: str
    email: str
    message: str
    status: str
    tier: str | None = None
    score: int | None = None


class WebhookResponse(BaseModel):
    """Acknowledgement for a newly accepted or duplicate webhook."""

    lead_id: UUID
    status: str
    duplicate: bool
    correlation_id: str
