from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL


class Settings(BaseSettings):
    """Load application configuration from environment variables or local `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="ignore",
    )

    POSTGRES_DB: str
    MIGRATION_DB_USER: SecretStr
    MIGRATION_DB_PASSWORD: SecretStr
    APP_DB_USER: SecretStr
    APP_DB_PASSWORD: SecretStr
    DATABASE_HOST: str = "postgres"
    DATABASE_PORT: int = Field(default=5432, ge=1, le=65535)

    REDIS_URL: SecretStr = SecretStr("redis://redis:6379/0")
    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"
    OPENAI_API_KEY: SecretStr | None = None
    LLM_API_URL: str | None = None
    OUTBOX_STALE_SECONDS: int = Field(default=120, gt=0)
    OUTBOX_MAX_ATTEMPTS: int = Field(default=8, gt=0)
    TENANT_RATE_LIMIT_REQUESTS: int = Field(default=100, gt=0)
    TENANT_RATE_LIMIT_WINDOW_SECONDS: int = Field(default=60, gt=0)
    TENANT_A_SLUG: str = "tenant-a"
    TENANT_A_WEBHOOK_SECRET: SecretStr
    TENANT_A_API_KEY: SecretStr
    TENANT_B_SLUG: str = "tenant-b"
    TENANT_B_WEBHOOK_SECRET: SecretStr
    TENANT_B_API_KEY: SecretStr

    @model_validator(mode="after")
    def validate_secrets(self):
        """Validate required settings without exposing any configured values."""
        required_secrets = {
            "MIGRATION_DB_USER": (self.MIGRATION_DB_USER, 1),
            "MIGRATION_DB_PASSWORD": (self.MIGRATION_DB_PASSWORD, 16),
            "APP_DB_USER": (self.APP_DB_USER, 1),
            "APP_DB_PASSWORD": (self.APP_DB_PASSWORD, 16),
            "TENANT_A_WEBHOOK_SECRET": (self.TENANT_A_WEBHOOK_SECRET, 32),
            "TENANT_A_API_KEY": (self.TENANT_A_API_KEY, 32),
            "TENANT_B_WEBHOOK_SECRET": (self.TENANT_B_WEBHOOK_SECRET, 32),
            "TENANT_B_API_KEY": (self.TENANT_B_API_KEY, 32),
        }
        for field_name, (secret, min_length) in required_secrets.items():
            value = secret.get_secret_value()
            if not value.strip() or value.startswith("REPLACE_"):
                raise ValueError(f"{field_name} must be set to a non-placeholder value")
            if len(value) < min_length:
                raise ValueError(
                    f"{field_name} must contain at least {min_length} characters"
                )
        if self.POSTGRES_DB.startswith("REPLACE_"):
            raise ValueError("POSTGRES_DB must be set to a local database name")
        api_key = (
            self.OPENAI_API_KEY.get_secret_value()
            if self.OPENAI_API_KEY is not None
            else ""
        )
        if bool(self.LLM_API_URL) != bool(api_key):
            raise ValueError("LLM_API_URL and OPENAI_API_KEY must be configured together")
        return self

    @property
    def database_url(self) -> URL:
        """Build the runtime SQLAlchemy URL without interpolating credentials manually."""
        return URL.create(
            "postgresql+asyncpg",
            username=self.APP_DB_USER.get_secret_value(),
            password=self.APP_DB_PASSWORD.get_secret_value(),
            host=self.DATABASE_HOST,
            port=self.DATABASE_PORT,
            database=self.POSTGRES_DB,
        )

    @property
    def migration_database_url(self) -> URL:
        """Build the separate owner-role URL used only by Alembic."""
        return URL.create(
            "postgresql+asyncpg",
            username=self.MIGRATION_DB_USER.get_secret_value(),
            password=self.MIGRATION_DB_PASSWORD.get_secret_value(),
            host=self.DATABASE_HOST,
            port=self.DATABASE_PORT,
            database=self.POSTGRES_DB,
        )

    @property
    def redis_url(self) -> str:
        """Return the broker URL for Celery and readiness checks."""
        return self.REDIS_URL.get_secret_value()


settings = Settings()
