"""Runtime configuration loaded from environment variables."""

from __future__ import annotations

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed application settings matching .env.example."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_env: str = "development"
    log_level: str = "INFO"

    database_url: str
    db_pool_min_size: int = Field(default=2, ge=1)
    db_pool_max_size: int = Field(default=20, ge=1)
    db_pool_acquire_timeout_ms: int = Field(default=3000, ge=100)
    db_statement_timeout_ms: int = Field(default=5000, ge=100)
    db_lock_timeout_ms: int = Field(default=3000, ge=100)

    redis_url: str

    jwt_secret: str = Field(min_length=1)
    jwt_ttl_seconds: int = Field(default=86400, ge=60)

    eval_enabled: bool = False
    eval_token_ttl_seconds: int = Field(default=604800, ge=60)

    payment_webhook_secret: str = ""

    rider_offline_seconds: int = Field(default=60, ge=5, le=3600)

    dispatch_radius_km: float = Field(default=5.0, gt=0, le=50)
    dispatch_offer_ttl_seconds: int = Field(default=30, ge=1, le=300)
    dispatch_retry_seconds: int = Field(default=2, ge=1, le=60)
    dispatch_round_cooldown_seconds: int = Field(default=30, ge=1, le=600)
    dispatch_poll_interval_ms: int = Field(default=200, ge=50, le=5000)
    dispatch_candidate_count: int = Field(default=100, ge=1, le=500)

    avg_speed_kmh: float = Field(default=20.0, gt=0, le=120)

    llm_api_key: str = ""
    llm_model: str = "gpt-4o-mini"
    llm_api_base_url: str = "https://api.openai.com/v1"
    llm_timeout_seconds: float = Field(default=8.0, gt=0, le=30.0)

    rate_limit_enabled: bool = True
    rate_limit_orders_per_min: int = Field(default=600, ge=1)
    rate_limit_pings_per_sec: int = Field(default=10, ge=1)
    rate_limit_support_per_min: int = Field(default=20, ge=1)
    rate_limit_login_per_min: int = Field(default=10, ge=1)

    surge_enabled: bool = True
    surge_ratio_threshold: float = Field(default=0.5, gt=0)
    surge_radius_multiplier: float = Field(default=1.5, ge=1.0, le=5.0)
    surge_near_tie_km: float = Field(default=0.5, ge=0.0, le=5.0)

    batching_enabled: bool = True
    batching_max_restaurant_distance_km: float = Field(default=0.5, gt=0, le=5.0)
    batching_max_detour_km: float = Field(default=1.5, gt=0, le=10.0)

    admin_email: str = ""
    admin_password: str = ""

    seed_demo: bool = False
    demo_customer_email: str = "customer@demo.example.com"
    demo_customer_password: str = ""
    demo_restaurant_email: str = "restaurant@demo.example.com"
    demo_restaurant_password: str = ""
    demo_rider_email: str = "rider@demo.example.com"
    demo_rider_password: str = ""
    demo_restaurant_lat: float = Field(default=12.9716, ge=-90, le=90)
    demo_restaurant_lng: float = Field(default=77.5946, ge=-180, le=180)

    @field_validator("log_level")
    @classmethod
    def normalize_log_level(cls, value: str) -> str:
        return value.strip().upper()

    @field_validator("db_pool_max_size")
    @classmethod
    def validate_pool_sizes(cls, max_size: int, info: object) -> int:
        # info.data holds validated fields declared earlier.
        data = getattr(info, "data", {})
        min_size = data.get("db_pool_min_size", 1)
        if max_size < min_size:
            raise ValueError("DB_POOL_MAX_SIZE must be >= DB_POOL_MIN_SIZE")
        return max_size


def load_settings() -> Settings:
    """Load and validate settings from the process environment and optional .env file."""
    return Settings()  # type: ignore[call-arg]
