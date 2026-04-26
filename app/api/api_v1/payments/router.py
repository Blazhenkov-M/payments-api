from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.api_v1.payments.schemas import PaymentCreate, PaymentRead
from app.api.api_v1.payments.service import PaymentNotFoundError, PaymentService
from app.core.dependencies import get_db, require_api_key

payments_router = APIRouter()


def get_payment_service(session: AsyncSession = Depends(get_db)) -> PaymentService:
    return PaymentService(session)


@payments_router.post('', response_model=PaymentRead)
async def create_payment(
    payload: PaymentCreate,
    response: Response,
    _: None = Depends(require_api_key),
    idempotency_key: Annotated[str | None, Header(alias='Idempotency-Key')] = None,
    payment_service: PaymentService = Depends(get_payment_service),
) -> PaymentRead:
    if idempotency_key is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail='Idempotency-Key header is required',
        )

    payment, created = await payment_service.create(payload, idempotency_key=idempotency_key)

    response.status_code = status.HTTP_202_ACCEPTED if created else status.HTTP_200_OK
    return PaymentRead.from_model(payment)


@payments_router.get('/{payment_id}', response_model=PaymentRead)
async def get_payment(
    payment_id: UUID,
    _: None = Depends(require_api_key),
    payment_service: PaymentService = Depends(get_payment_service),
) -> PaymentRead:
    try:
        payment = await payment_service.get(payment_id)
    except PaymentNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    return PaymentRead.from_model(payment)


router = APIRouter()
router.include_router(payments_router, prefix='/payments', tags=['payments'])
