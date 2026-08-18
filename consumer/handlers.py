import logging
import uuid
from datetime import UTC, datetime

from app.database import AsyncSessionLocal
from app.models.payment import Payment, PaymentStatus
from app.repositories.payment_repo import PaymentRepository
from consumer.gateway import process_payment_via_gateway
from consumer.webhook import send_webhook

logger = logging.getLogger("consumer.handlers")


async def _run_gateway_and_persist(session, repo: PaymentRepository, payment: Payment) -> Payment:
    result = await process_payment_via_gateway(str(payment.id))
    payment.status = PaymentStatus.SUCCEEDED if result.success else PaymentStatus.FAILED
    payment.gateway_reference = result.gateway_reference
    payment.failure_reason = result.error
    payment.processed_at = datetime.now(UTC)
    session.add(payment)
    await session.commit()
    await session.refresh(payment)
    logger.info("Payment %s processed with status %s", payment.id, payment.status)
    return payment


async def _mark_webhook_delivered(payment_id: uuid.UUID) -> None:
    async with AsyncSessionLocal() as session:
        repo = PaymentRepository(session)
        payment = await repo.get_by_id(payment_id)
        if payment is None:
            return
        payment.webhook_delivered_at = datetime.now(UTC)
        session.add(payment)
        await session.commit()


async def handle_payment_created(body: dict) -> None:
    """Processes a single `payment.created` event.

    Split into two idempotent stages so that message-level redelivery
    (RabbitMQ retries/DLQ) behaves correctly:

    1. Gateway call - runs exactly once. If the payment is still PENDING we
       call the (emulated) gateway and persist succeeded/failed. If it's no
       longer PENDING (a previous attempt already got a gateway result),
       this stage is skipped entirely - we don't charge/call the gateway
       twice just because the webhook failed to deliver last time.
    2. Webhook delivery - runs until `webhook_delivered_at` is set. This is
       what actually gets retried on message redelivery, since a webhook
       failure must not be silently swallowed by treating the payment as
       "already handled".
    """
    payment_id = uuid.UUID(body["payment_id"])

    async with AsyncSessionLocal() as session:
        repo = PaymentRepository(session)
        payment = await repo.get_by_id(payment_id)

        if payment is None:
            logger.error("Payment %s not found, dropping event", payment_id)
            return

        if payment.webhook_delivered_at is not None:
            logger.info("Payment %s already fully processed, skipping", payment_id)
            return

        if payment.status == PaymentStatus.PENDING:
            payment = await _run_gateway_and_persist(session, repo, payment)
        else:
            logger.info(
                "Payment %s already has gateway result %s, retrying webhook only",
                payment_id,
                payment.status,
            )

    webhook_payload = {
        "payment_id": str(payment.id),
        "status": payment.status.value,
        "gateway_reference": payment.gateway_reference,
        "error": payment.failure_reason,
        "processed_at": payment.processed_at.isoformat() if payment.processed_at else None,
    }
    # Raises WebhookDeliveryError after all internal retries are exhausted;
    # that propagates up to the message-level retry/DLQ handling.
    await send_webhook(payment.webhook_url, webhook_payload)
    await _mark_webhook_delivered(payment.id)
