from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Values that are published in this repository and must never reach production.
PUBLIC_DEFAULTS = frozenset({"dev_webhook_secret", "dev_merchant_secret", "change_me"})


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    APP_ENV: str = "production"  # local use must set "development"
    ADMIN_USERNAME: str = "admin"
    ADMIN_PASSWORD: str = ""  # empty = no login (development only)
    DATABASE_URL: str = "postgresql://paysentinel:paysentinel@localhost:5433/paysentinel"
    RAZORPAY_WEBHOOK_SECRET: str = "dev_webhook_secret"
    WORKER_POLL_INTERVAL: float = 0.5
    MERCHANT_WEBHOOK_URL: str = "http://localhost:9000/events"
    MERCHANT_WEBHOOK_SECRET: str = "dev_merchant_secret"
    EVENT_MAX_ATTEMPTS: int = 8
    # A delivery is retried for about a day before it is dead-lettered.
    DELIVERY_MAX_ATTEMPTS: int = 50
    DELIVERY_MAX_AGE_SECONDS: int = 86400
    DELIVERY_BACKOFF_BASE: float = 1.0
    DELIVERY_BACKOFF_CAP: float = 3600.0
    DELIVERY_LEASE_SECONDS: float = 30.0
    DELIVERY_CONCURRENCY: int = 10
    DELIVERY_TIMEOUT: float = 5.0
    GATEWAY_API_BASE_URL: str = "http://localhost:9100"
    RECONCILE_INTERVAL: float = 30.0
    RECONCILE_MIN_AGE_SECONDS: int = 30
    RECONCILE_LOOKBACK_SECONDS: int = 86400
    RECONCILE_MAX_RPS: float = 5.0
    RECONCILE_PAGE_SIZE: int = Field(default=100, ge=1, le=100)  # Razorpay's maximum
    # Unfinished payments this recent are re-checked one by one (late authorization).
    RECONCILE_RECHECK_SECONDS: int = 432000
    RECONCILE_RECHECK_LIMIT: int = 50
    # One payment is fetched again at most this often.
    RECONCILE_RECHECK_EVERY_SECONDS: int = 600
    # Most passes list only this recent window. A full pass over the lookback
    # runs at start-up and then once per sweep interval.
    RECONCILE_RECENT_SECONDS: int = 900
    RECONCILE_SWEEP_INTERVAL: float = 3600.0
    RAZORPAY_KEY_ID: str = ""
    RAZORPAY_KEY_SECRET: str = ""
    METRICS_PORT: int = 0  # workers only; 0 = off
    # Public "inject failures" demo. Only with the simulator and mock merchant.
    DEMO_MODE: bool = False
    DEMO_SIMULATOR_URL: str = "http://localhost:9100"
    DEMO_MERCHANT_URL: str = "http://localhost:9000"
    DEMO_COOLDOWN_SECONDS: int = 60

    @model_validator(mode="after")
    def _check_production(self) -> "Settings":
        if self.APP_ENV == "development":  # anything else, typos included, is checked
            return self
        weak = [
            name
            for name in ("RAZORPAY_WEBHOOK_SECRET", "MERCHANT_WEBHOOK_SECRET", "ADMIN_PASSWORD")
            if getattr(self, name) in PUBLIC_DEFAULTS or len(getattr(self, name)) < 12
        ]
        if weak:
            raise ValueError(
                "Refusing to start in production. Set values of 12+ characters for: "
                + ", ".join(weak)
            )
        if self.DEMO_MODE and self.RAZORPAY_KEY_ID:
            raise ValueError("DEMO_MODE must not be combined with real Razorpay keys")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()
