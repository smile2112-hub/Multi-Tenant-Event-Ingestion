import pytest

from app.services import qualification
from app.schemas import QualificationOutput


class FakeResponse:
    status_code = 200

    def __init__(self, body):
        self.body = body

    def raise_for_status(self):
        return None

    def json(self):
        return self.body


class FakeClient:
    def __init__(self):
        self.requests = []
        self.responses = [
            FakeResponse(
                {
                    "score": "85",
                    "tier": "HOT",
                    "intent_category": "demo_request",
                    "reasoning": "Asked for a product demonstration.",
                }
            ),
            FakeResponse(
                {
                    "score": 85,
                    "tier": "HOT",
                    "intent_category": "demo_request",
                    "reasoning": "Asked for a product demonstration.",
                }
            ),
        ]

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return False

    async def post(self, url, json, headers):
        self.requests.append(json)
        return self.responses[len(self.requests) - 1]


@pytest.mark.asyncio
async def test_invalid_llm_result_is_corrected_and_source_metadata_is_sent(monkeypatch):
    client = FakeClient()
    monkeypatch.setattr(
        qualification.httpx, "AsyncClient", lambda timeout: client
    )
    source_metadata = {"campaign": "spring", "source": "web"}

    result = await qualification.qualify(
        {
            "lead_id": "lead-1",
            "name": "Synthetic Lead",
            "company": "Example Co",
            "email": "lead@example.invalid",
            "message": "Please send product pricing.",
            "source_metadata": source_metadata,
        }
    )

    assert isinstance(result, QualificationOutput)
    assert len(client.requests) == 2
    assert client.requests[0]["source_metadata"] == source_metadata
    assert client.requests[1]["source_metadata"] == source_metadata
    assert "correction" not in client.requests[0]
    assert "correction" in client.requests[1]
