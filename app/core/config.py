from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=(".env.local", ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    database_url: str | None = None
    redis_url: str | None = None
    jwt_secret: str | None = None
    webhook_secret: str | None = None
    eval_enabled: bool = False
    groq_api_key: str | None = None
    jwt_ttl_hours: int = 24
    dispatch_radii: str = "3,6,10"
    offer_ttl_seconds: int = 30
    rider_offline_seconds: int = 60
    ping_interval_seconds: int = 5
    rate_limit_enabled: bool = True
    rate_limit_global: int = 1200
    rate_limit_location: int = 120
    rate_limit_support: int = 30
    admin_email: str | None = None
    admin_password: str | None = None
    port: int = 8000


@lru_cache
def get_settings() -> Settings:
    return Settings()
