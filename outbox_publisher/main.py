"""Outbox relay process.

Implements the second half of the Outbox pattern: periodically polls the
`outbox_events` table for PENDING rows (locked with SELECT ... FOR UPDATE
SKIP LOCKED so several instances could run concurrently), publishes each one
to RabbitMQ, and marks it PUBLISHED in the same transaction that produced the
lock. If publishing raises, the row stays PENDING (its `attempts` counter is
bumped) and will be retried on the next poll -> at-least-once delivery.
"""

import asyncio
import logging
from datetime import UTC, datetime

from faststream.rabbit import RabbitBroker

from app.config import get_settings
from app.database import AsyncSessionLocal
from app.messaging import MAIN_EXCHANGE
from app.models.outbox import OutboxStatus
from app.repositories.outbox_repo import OutboxRepository

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("outbox_publisher")

settings = get_settings()


async def publish_pending_batch(broker: RabbitBroker) -> int:
    async with AsyncSessionLocal() as session:
        async with session.begin():
            repo = OutboxRepository(session)
            events = await repo.fetch_pending_batch(settings.outbox_batch_size)

            for event in events:
                try:
                    await broker.publish(
                        event.payload,
                        exchange=MAIN_EXCHANGE,
                        routing_key=event.routing_key,
                        headers={"x-retry-count": "0", "x-outbox-event-id": str(event.id)},
                    )
                    event.status = OutboxStatus.PUBLISHED
                    event.published_at = datetime.now(UTC)
                    logger.info("Published outbox event %s (%s)", event.id, event.event_type)
                except Exception:
                    event.attempts += 1
                    logger.exception("Failed to publish outbox event %s, will retry", event.id)

            return len(events)


async def run() -> None:
    broker = RabbitBroker(settings.rabbitmq_url)
    await broker.connect()
    await broker.declare_exchange(MAIN_EXCHANGE)
    logger.info("Outbox publisher started, polling every %ss", settings.outbox_poll_interval_seconds)

    try:
        while True:
            try:
                published = await publish_pending_batch(broker)
                if published:
                    logger.info("Published %s outbox event(s)", published)
            except Exception:
                logger.exception("Error while polling outbox table")
            await asyncio.sleep(settings.outbox_poll_interval_seconds)
    finally:
        await broker.close()


if __name__ == "__main__":
    asyncio.run(run())
