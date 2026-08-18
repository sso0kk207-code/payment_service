import uuid

from fastapi import APIRouter, Depends, HTTPException, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_idempotency_key
from app.core.exceptions import PaymentNotFoundError
from app.core.security import verify_api_key
from app.database import get_db
from app.schemas.payment import (
    PaymentCreateRequest,
    PaymentCreateResponse,
    PaymentDetailResponse,
)
from app.services.payment_service import PaymentService

router = APIRouter(prefix="/api/v1/payments", tags=["payments"], dependencies=[Depends(verify_api_key)])


@router.post(
    "",
    response_model=PaymentCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_payment(
    request: PaymentCreateRequest,
    response: Response,
    idempotency_key: str = Depends(get_idempotency_key),
    session: AsyncSession = Depends(get_db),
) -> PaymentCreateResponse:
    service = PaymentService(session)
    payment, created = await service.create_payment(request, idempotency_key)

    if not created:
        # Same Idempotency-Key seen before: return the original result, no new
        # payment/event was created.
        response.status_code = status.HTTP_200_OK

    return PaymentCreateResponse(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at,
    )


@router.get("/{payment_id}", response_model=PaymentDetailResponse)
async def get_payment(
    payment_id: uuid.UUID,
    session: AsyncSession = Depends(get_db),
) -> PaymentDetailResponse:
    service = PaymentService(session)
    try:
        payment = await service.get_payment(payment_id)
    except PaymentNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    return PaymentDetailResponse.model_validate(payment)
