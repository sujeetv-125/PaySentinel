from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    DATABASE_URL: str = "postgresql://paysentinel:paysentinel@localhost:5433/paysentinel"
    RAZORPAY_WEBHOOK_SECRET: str = "dev_webhook_secret"
    WORKER_POLL_INTERVAL: float = 0.5
    MERCHANT_WEBHOOK_URL: str = "http://localhost:9000/events"
    MERCHANT_WEBHOOK_SECRET: str = "dev_merchant_secret"
    DELIVERY_MAX_ATTEMPTS: int = 6
    DELIVERY_BACKOFF_BASE: float = 1.0
    DELIVERY_BACKOFF_CAP: float = 60.0
    DELIVERY_TIMEOUT: float = 5.0
    GATEWAY_API_BASE_URL: str = "http://localhost:9100"
    RECONCILE_INTERVAL: float = 30.0
    RECONCILE_MIN_AGE_SECONDS: int = 30
    RECONCILE_LOOKBACK_SECONDS: int = 86400
    RECONCILE_MAX_RPS: float = 5.0
    RECONCILE_PAGE_SIZE: int = 100


@lru_cache
def get_settings() -> Settings:
    return Settings()
