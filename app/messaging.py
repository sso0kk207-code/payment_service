"""Shared RabbitMQ topology used by both the outbox publisher and the
consumer. Kept in one place so the exchange/queue/DLQ wiring can't drift
between the two processes.

Topology
--------
payments (topic exchange)
  -> payments.new            (main work queue, routing key "payments.new")

payments.dlx (topic exchange, dead-letter exchange)
  -> payments.new.retry.1    (TTL 2s,  dead-letters back to "payments" / "payments.new")
  -> payments.new.retry.2    (TTL 4s,  dead-letters back to "payments" / "payments.new")
  -> payments.new.retry.3    (TTL 8s,  dead-letters back to "payments" / "payments.new")
  -> payments.new.dlq        (final resting place after 3 failed attempts)

The consumer does NOT rely on RabbitMQ's automatic nack-based dead-lettering;
it explicitly republishes failed messages to the appropriate retry queue
(via payments.dlx) with an incremented `x-retry-count` header, and after
`max_message_retries` attempts, publishes to the DLQ with the routing key
"payments.new.dead". This gives full control over the exponential backoff
schedule and keeps the retry count visible/inspectable in the message headers.
"""

from faststream.rabbit import RabbitExchange, RabbitQueue
from faststream.rabbit.schemas import ExchangeType

from app.config import get_settings

settings = get_settings()

RETRY_DELAYS_MS = [2_000, 4_000, 8_000]  # exponential backoff: 2s, 4s, 8s

MAIN_EXCHANGE = RabbitExchange(settings.payments_exchange, type=ExchangeType.TOPIC, durable=True)
DLX_EXCHANGE = RabbitExchange(settings.payments_dlx, type=ExchangeType.TOPIC, durable=True)

QUEUE_NEW = RabbitQueue(
    settings.queue_new,
    routing_key=settings.queue_new,
    durable=True,
)

DLQ_ROUTING_KEY = f"{settings.queue_new}.dead"
QUEUE_DLQ = RabbitQueue(
    settings.queue_dlq,
    routing_key=DLQ_ROUTING_KEY,
    durable=True,
)


def retry_queue(attempt: int) -> RabbitQueue:
    """attempt is 1-based (1st retry, 2nd retry, 3rd retry)."""
    ttl_ms = RETRY_DELAYS_MS[attempt - 1]
    routing_key = f"{settings.queue_new}.retry.{attempt}"
    return RabbitQueue(
        f"{settings.queue_new}.retry.{attempt}",
        routing_key=routing_key,
        durable=True,
        arguments={
            "x-message-ttl": ttl_ms,
            "x-dead-letter-exchange": settings.payments_exchange,
            "x-dead-letter-routing-key": settings.queue_new,
        },
    )


def retry_routing_key(attempt: int) -> str:
    return f"{settings.queue_new}.retry.{attempt}"
