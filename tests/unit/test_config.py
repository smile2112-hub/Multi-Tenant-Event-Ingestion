import pytest
from pydantic import ValidationError

from app.config import Settings


VALID_SETTINGS = {
    "POSTGRES_DB": "test_imperion_lead_db",
    "MIGRATION_DB_USER": "test_migration_user",
    "MIGRATION_DB_PASSWORD": "test-only-migration-password",
    "APP_DB_USER": "test_runtime_user",
    "APP_DB_PASSWORD": "test-only-runtime-password",
    "TENANT_A_WEBHOOK_SECRET": "test-only-tenant-a-webhook-secret-value",
    "TENANT_A_API_KEY": "test-only-tenant-a-api-key-value",
    "TENANT_B_WEBHOOK_SECRET": "test-only-tenant-b-webhook-secret-value",
    "TENANT_B_API_KEY": "test-only-tenant-b-api-key-value",
}


def build_settings(**overrides) -> Settings:
    """Construct settings independently of the developer's local environment."""
    return Settings(_env_file=None, **(VALID_SETTINGS | overrides))


def test_settings_reject_placeholder_secret_without_echoing_value():
    with pytest.raises(ValidationError) as error:
        build_settings(TENANT_A_API_KEY="REPLACE_WITH_TENANT_A_API_KEY")

    assert "TENANT_A_API_KEY" in str(error.value)
    assert "REPLACE_WITH_TENANT_A_API_KEY" not in str(error.value)


@pytest.mark.parametrize(
    "overrides",
    [
        {"LLM_API_URL": "https://llm.example.invalid/v1"},
        {"OPENAI_API_KEY": "test-only-api-key"},
    ],
)
def test_settings_require_llm_url_and_api_key_together(overrides):
    with pytest.raises(ValidationError, match="must be configured together"):
        build_settings(**overrides)
