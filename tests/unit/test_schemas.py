import pytest
from pydantic import ValidationError

from app.schemas import LeadPayload, QualificationOutput


@pytest.mark.parametrize("field", ["external_lead_id", "name", "email"])
def test_lead_payload_rejects_blank_required_fields(field):
    payload = {
        "external_lead_id": "lead-123",
        "name": "Lead Name",
        "company": "Lead Company",
        "email": "lead@company.invalid",
    }
    payload[field] = "   "

    with pytest.raises(ValidationError):
        LeadPayload.model_validate(payload)


def test_lead_payload_trims_required_fields():
    payload = LeadPayload.model_validate(
        {
            "external_lead_id": " lead-123 ",
            "name": " Lead Name ",
            "email": " lead@company.invalid ",
        }
    )

    assert payload.external_lead_id == "lead-123"
    assert payload.name == "Lead Name"
    assert payload.email == "lead@company.invalid"


@pytest.mark.parametrize("tier", ["HOT", "WARM", "COLD"])
def test_qualification_output_accepts_valid_result(tier):
    result = QualificationOutput.model_validate(
        {
            "score": 85,
            "tier": tier,
            "intent_category": "demo_request",
            "reasoning": "Asked for a product demonstration.",
        }
    )
    assert result.tier == tier


@pytest.mark.parametrize(
    "payload",
    [
        {"score": 101, "tier": "HOT", "intent_category": "demo", "reasoning": "ok"},
        {"score": 20, "tier": "INVALID", "intent_category": "demo", "reasoning": "ok"},
        {"score": "20", "tier": "COLD", "intent_category": "demo", "reasoning": "ok"},
        {"score": 20, "tier": "WARM", "intent_category": "  ", "reasoning": "ok"},
        {
            "score": 20,
            "tier": "WARM",
            "intent_category": "demo",
            "reasoning": "x" * 251,
        },
    ],
)
def test_qualification_output_rejects_invalid_results(payload):
    with pytest.raises(ValidationError):
        QualificationOutput.model_validate(payload)
