import os


def _flag(name: str) -> bool:
    value = os.getenv(name, "false").lower()
    if value not in ("1", "true", "yes", "0", "false", "no"):
        raise ValueError(f"{name} must be a boolean")
    return value in ("1", "true", "yes")


class Settings:
    APP_HOST: str = os.getenv("APP_HOST", "0.0.0.0")
    APP_PORT: int = int(os.getenv("APP_PORT", "8000"))

    CLICKHOUSE_HOST: str = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    CLICKHOUSE_PORT: int = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    CLICKHOUSE_USER: str = os.getenv("CLICKHOUSE_USER", "default")
    CLICKHOUSE_PASSWORD: str = os.getenv("CLICKHOUSE_PASSWORD", "")
    CLICKHOUSE_DATABASE: str = os.getenv("CLICKHOUSE_DATABASE", "pipewatch")

    REDIS_HOST: str = os.getenv("REDIS_HOST", "redis")
    REDIS_PORT: int = int(os.getenv("REDIS_PORT", "6379"))
    REDIS_DB: int = int(os.getenv("REDIS_DB", "0"))
    REDIS_KEY_PREFIX: str = os.getenv("REDIS_KEY_PREFIX", "pipewatch")

    PLATFORM_AUTH_ENABLED: bool = _flag("PLATFORM_AUTH_ENABLED")
    AUTHFORTRESS_URL: str = os.getenv("AUTHFORTRESS_URL", "")
    AUTHFORTRESS_TIMEOUT_SECONDS: float = float(os.getenv("AUTHFORTRESS_TIMEOUT_SECONDS", "5"))
    CALLBACK_TRUSTED_ORIGINS: str = os.getenv("CALLBACK_TRUSTED_ORIGINS", "")
    TELEGRAM_NOTIFICATIONS_ENABLED: bool = _flag("TELEGRAM_NOTIFICATIONS_ENABLED")

    APP_BATCH_FLUSH_INTERVAL_SECONDS: float = float(
        os.getenv("APP_BATCH_FLUSH_INTERVAL_SECONDS", "1")
    )
    APP_BATCH_SIZE: int = int(os.getenv("APP_BATCH_SIZE", "1000"))
    APP_QUEUE_MAXSIZE: int = int(os.getenv("APP_QUEUE_MAXSIZE", "20000"))

    REDIS_PUBLISH_ENABLED: bool = os.getenv("REDIS_PUBLISH_ENABLED", "true").lower() in (
        "1",
        "true",
        "yes",
        "y",
    )

    METRICS_ENABLED: bool = os.getenv("METRICS_ENABLED", "true").lower() in (
        "1",
        "true",
        "yes",
        "y",
    )

    # Alert engine
    ALERT_EVAL_INTERVAL_SECONDS: float = float(
        os.getenv("ALERT_EVAL_INTERVAL_SECONDS", "30")
    )
    ALERT_COOLDOWN_SECONDS: float = float(
        os.getenv("ALERT_COOLDOWN_SECONDS", "300")
    )
    # Notification budgets: a firing consumes one unit per scope. Suppressed firings
    # are counted but never delivered and never stored as events.
    ALERT_TENANT_BUDGET: int = int(os.getenv("ALERT_TENANT_BUDGET", "10"))
    ALERT_TENANT_BUDGET_SECONDS: int = int(os.getenv("ALERT_TENANT_BUDGET_SECONDS", "600"))
    ALERT_GLOBAL_BUDGET: int = int(os.getenv("ALERT_GLOBAL_BUDGET", "60"))
    ALERT_GLOBAL_BUDGET_SECONDS: int = int(os.getenv("ALERT_GLOBAL_BUDGET_SECONDS", "60"))
    # Advertised to producers on 429/503 so they back off instead of hammering a full
    # backlog or an unavailable dependency.
    APP_RETRY_AFTER_SECONDS: int = int(os.getenv("APP_RETRY_AFTER_SECONDS", "5"))

    # A batch that fails to flush this many times in one process is quarantined so the
    # pipeline keeps advancing instead of blocking on a permanent poison record.
    APP_FLUSH_MAX_ATTEMPTS: int = int(os.getenv("APP_FLUSH_MAX_ATTEMPTS", "5"))
    APP_DEAD_LETTER_MAX_ENTRIES: int = int(os.getenv("APP_DEAD_LETTER_MAX_ENTRIES", "1000"))
    APP_DEAD_LETTER_TTL_SECONDS: int = int(os.getenv("APP_DEAD_LETTER_TTL_SECONDS", "604800"))
    TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")


settings = Settings()
