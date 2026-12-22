"""Runtime settings deliberately separated from hot-reloadable team policy."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Process-level configuration sourced from environment variables."""

    model_config = SettingsConfigDict(env_prefix="GATEWAY_", env_file=".env", extra="ignore")

    environment: str = "development"
    config_path: Path = Path("config/teams.yaml")
    redis_url: str | None = "redis://localhost:6379/0"
    redis_required: bool = False
    admin_api_key: str = "demo-admin-key"
    openai_base_url: str = "http://localhost:9001"
    openai_api_key: str | None = None
    anthropic_base_url: str = "http://localhost:9002"
    anthropic_api_key: str | None = None
    ollama_base_url: str = "http://localhost:9003"
    provider_timeout_seconds: float = Field(default=20.0, gt=0)
    provider_max_connections: int = Field(default=512, ge=1, le=10_000)
    provider_max_keepalive_connections: int = Field(default=256, ge=0, le=10_000)
    upstream_concurrency: int = Field(default=256, ge=1, le=10_000)
    retry_attempts: int = Field(default=3, ge=1, le=5)
    retry_base_delay_seconds: float = Field(default=0.1, gt=0, le=5)
    circuit_failure_threshold: int = Field(default=3, ge=1)
    circuit_window_seconds: int = Field(default=30, ge=1)
    circuit_cooldown_seconds: int = Field(default=20, ge=1)
    health_check_interval_seconds: int = Field(default=30, ge=5)
    # Keep this aligned with the default circuit threshold: a provider gets a
    # chance to trip its circuit before the health monitor marks it fully down.
    health_failure_threshold: int = Field(default=5, ge=1)
    disable_background_healthcheck: bool = False
    otlp_endpoint: str | None = None
    log_level: str = "INFO"
    # The public demo. A page on another domain may call the API from these
    # comma-separated origins, or from anywhere with "*".
    cors_origins: str = ""
    # Where `/` sends people when the demo's page is hosted somewhere else.
    site_url: str | None = None
    # A private gateway per visitor, see app/sandbox.py.
    sandbox_enabled: bool = False
    sandbox_max: int = Field(default=24, ge=1, le=500)
    sandbox_idle_seconds: int = Field(default=600, ge=60)


@lru_cache
def get_settings() -> Settings:
    return Settings()
