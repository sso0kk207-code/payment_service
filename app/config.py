from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Postgres
    postgres_user: str = "payments"
    postgres_password: str = "payments"
    postgres_db: str = "payments"
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    database_url: str | None = None

    # RabbitMQ
    rabbitmq_url: str = "amqp://guest:guest@rabbitmq:5672/"

    # Auth
    api_key: str = "super-secret-api-key"

    # Payment gateway emulation
    gateway_min_delay_seconds: float = 2
    gateway_max_delay_seconds: float = 5
    gateway_success_rate: float = 0.9

    # Webhook delivery
    webhook_timeout_seconds: float = 5
    webhook_max_attempts: int = 3

    # Outbox publisher
    outbox_poll_interval_seconds: float = 1
    outbox_batch_size: int = 20

    # RabbitMQ topology
    payments_exchange: str = "payments"
    payments_dlx: str = "payments.dlx"
    queue_new: str = "payments.new"
    queue_dlq: str = "payments.new.dlq"
    max_message_retries: int = 3

    @property
    def sqlalchemy_database_url(self) -> str:
        if self.database_url:
            return self.database_url
        return (
            f"postgresql+asyncpg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
