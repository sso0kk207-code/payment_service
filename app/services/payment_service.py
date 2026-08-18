import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core.exceptions import PaymentNotFoundError
from app.models.outbox import OutboxEvent
from app.models.payment import Payment
from app.repositories.outbox_repo import OutboxRepository
from app.repositories.payment_repo import PaymentRepository
from app.schemas.payment import PaymentCreateRequest

settings = get_settings()


class PaymentService:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._payments = PaymentRepository(session)
        self._outbox = OutboxRepository(session)

    async def create_payment(
        self, request: PaymentCreateRequest, idempotency_key: str
    ) -> tuple[Payment, bool]:
        """Create a payment, guarded by the Idempotency-Key.
        Returns (payment, created) where created=False means an existing
        payment for this idempotency key was returned instead of creating
        a duplicate.
        """
        existing = await self._payments.get_by_idempotency_key(idempotency_key)
        if existing is not None:
            return existing, False

        payment = Payment(
            idempotency_key=idempotency_key,
            amount=request.amount,
            currency=request.currency,
            description=request.description,
            payment_metadata=request.metadata,
            webhook_url=str(request.webhook_url),
        )
        self._payments.add(payment)
        # Flush so payment.id is populated before we build the outbox payload.
        await self._session.flush()

        event = OutboxEvent(
            aggregate_id=payment.id,
            event_type="payment.created",
            routing_key=settings.queue_new,
            payload={
                "payment_id": str(payment.id),
                "idempotency_key": payment.idempotency_key,
                "amount": str(payment.amount),
                "currency": payment.currency.value,
                "webhook_url": payment.webhook_url,
            },
        )
        self._outbox.add(event)

        await self._session.commit()
        await self._session.refresh(payment)
        return payment, True

    async def get_payment(self, payment_id: uuid.UUID) -> Payment:
        payment = await self._payments.get_by_id(payment_id)
        if payment is None:
            raise PaymentNotFoundError(f"Payment {payment_id} not found")
        return payment
