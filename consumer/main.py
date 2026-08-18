import logging

from faststream import FastStream
from faststream.rabbit import RabbitBroker, RabbitMessage

from app.config import get_settings
from app.messaging import (
    DLQ_ROUTING_KEY,
    DLX_EXCHANGE,
    MAIN_EXCHANGE,
    QUEUE_DLQ,
    QUEUE_NEW,
    retry_queue,
    retry_routing_key,
)
from consumer.handlers import handle_payment_created

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("consumer")

settings = get_settings()

broker = RabbitBroker(settings.rabbitmq_url)
app = FastStream(broker)


@app.after_startup
async def declare_topology() -> None:
    # Declare exchanges/queues up front so the retry/DLQ chain exists even
    # before the first failure happens. The main queue itself is declared
    # and bound automatically by @broker.subscriber below.
    dlx_exchange = await broker.declare_exchange(DLX_EXCHANGE)

    dlq = await broker.declare_queue(QUEUE_DLQ)
    await dlq.bind(dlx_exchange, routing_key=DLQ_ROUTING_KEY)

    for attempt in (1, 2, 3):
        queue_def = retry_queue(attempt)
        queue = await broker.declare_queue(queue_def)
        await queue.bind(dlx_exchange, routing_key=retry_routing_key(attempt))


@broker.subscriber(QUEUE_NEW, MAIN_EXCHANGE)
async def on_payment_new(body: dict, message: RabbitMessage) -> None:
    retry_count = int((message.headers or {}).get("x-retry-count", "0"))

    try:
        await handle_payment_created(body)
    except Exception as exc:  # noqa: BLE001 - deliberately broad: any failure -> retry/DLQ
        logger.exception("Failed to process message (attempt %s): %s", retry_count, exc)
        await _route_failed_message(body, retry_count, str(exc))
    # No re-raise: FastStream acks the original delivery either way, since
    # failure handling has already been dealt with by republishing above.


async def _route_failed_message(body: dict, retry_count: int, error: str) -> None:
    if retry_count < settings.max_message_retries:
        next_attempt = retry_count + 1
        logger.warning(
            "Scheduling retry %s/%s for payment_id=%s",
            next_attempt,
            settings.max_message_retries,
            body.get("payment_id"),
        )
        await broker.publish(
            body,
            exchange=DLX_EXCHANGE,
            routing_key=retry_routing_key(next_attempt),
            headers={"x-retry-count": str(next_attempt), "x-last-error": error},
        )
    else:
        logger.error(
            "Exhausted retries for payment_id=%s, sending to DLQ", body.get("payment_id")
        )
        await broker.publish(
            body,
            exchange=DLX_EXCHANGE,
            routing_key=DLQ_ROUTING_KEY,
            headers={"x-retry-count": str(retry_count), "x-last-error": error},
        )


if __name__ == "__main__":
    import asyncio

    asyncio.run(app.run())
