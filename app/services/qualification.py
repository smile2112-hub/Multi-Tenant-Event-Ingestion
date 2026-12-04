import asyncio
from typing import Any

import httpx
from pydantic import ValidationError

from app.config import settings
from app.schemas import QualificationOutput


class TransientLLMError(Exception):
    """Temporary upstream failure that the outbox worker may retry."""

    pass


class InvalidLLMOutput(Exception):
    """Invalid or non-retryable LLM result that should be dead-lettered."""

    pass


async def qualify(payload: dict[str, Any]) -> QualificationOutput:
    """Call the configured LLM and validate its response, correcting one invalid result."""
    headers: dict[str, str] = {"Content-Type": "application/json"}
    api_key = (
        settings.OPENAI_API_KEY.get_secret_value()
        if settings.OPENAI_API_KEY is not None
        else ""
    )
    request_payload = {
        "lead_id": payload["lead_id"],
        "name": payload["name"],
        "company": payload["company"],
        "email": payload["email"],
        "message": payload["message"],
        "source_metadata": payload.get("source_metadata", {}),
    }
    if settings.LLM_API_URL:
        url = settings.LLM_API_URL
        headers["Authorization"] = f"Bearer {api_key}"
    else:
        url = settings.MOCK_LLM_URL

    correction: str | None = None
    validation_issues = "invalid JSON response"
    async with httpx.AsyncClient(timeout=10) as client:
        for attempt in range(2):
            try:
                attempt_payload = dict(request_payload)
                if correction is not None:
                    attempt_payload["correction"] = correction
                response = await client.post(url, json=attempt_payload, headers=headers)
                if response.status_code in {429, 502, 503, 504}:
                    raise TransientLLMError(f"LLM returned HTTP {response.status_code}")
                response.raise_for_status()
                try:
                    return QualificationOutput.model_validate(response.json())
                except (ValueError, ValidationError) as exc:
                    if isinstance(exc, ValidationError):
                        validation_issues = ", ".join(
                            f"{'.'.join(str(part) for part in issue['loc'])} ({issue['type']})"
                            for issue in exc.errors(include_input=False)
                        )
                    else:
                        validation_issues = "invalid JSON response"
                    correction = (
                        "The previous response was invalid. Return only a JSON object "
                        "with score as an integer from 0 to 100, tier as HOT, WARM, or "
                        "COLD, a non-empty intent_category, and reasoning no longer "
                        "than 250 characters."
                    )
            except (httpx.TimeoutException, httpx.NetworkError) as exc:
                raise TransientLLMError("LLM request timed out or failed") from exc
            except httpx.HTTPStatusError as exc:
                raise InvalidLLMOutput(
                    f"LLM returned non-retryable HTTP {exc.response.status_code}"
                ) from exc
            await asyncio.sleep(0.05 * (attempt + 1))
    raise InvalidLLMOutput(
        f"LLM output remained invalid after 2 attempts: {validation_issues}"
    )
