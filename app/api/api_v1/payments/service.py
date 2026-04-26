from __future__ import annotations

import asyncio
import logging
from typing import Any
from uuid import UUID

import httpx
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.api_v1.payments.schemas import PaymentCreate
from app.core.config import get_settings
from app.database.models.outbox import create_outbox_event
from app.database.models.payment import (
    Payment,
    create_payment,
    get_payment_by_id,
    get_payment_by_idempotency_key,
)
from app.messaging.producer import PAYMENTS_NEW_TOPIC, WEBHOOK_DLQ_QUEUE

logger = logging.getLogger(__name__)

WEBHOOK_TIMEOUT_SECONDS = 10.0
WEBHOOK_BACKOFF_BASE_SECONDS = 2.0


class PaymentNotFoundError(Exception):
    pass


class PaymentIdempotencyConflictError(Exception):
    pass


class PaymentService:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create(self, payload: PaymentCreate, idempotency_key: str) -> tuple[Payment, bool]:
        async with self.session.begin():
            async with self.session.begin_nested():
                try:
                    payment = await create_payment(
                        self.session,
                        amount=payload.amount,
                        currency=payload.currency.value,
                        description=payload.description,
                        metadata=payload.metadata,
                        idempotency_key=idempotency_key,
                        webhook_url=payload.webhook_url,
                    )
                    await create_outbox_event(
                        self.session,
                        topic=PAYMENTS_NEW_TOPIC,
                        payload={'payment_id': str(payment.id)},
                    )
                    return payment, True
                except IntegrityError:
                    await self.session.rollback()

            existing_payment = await get_payment_by_idempotency_key(
                self.session, idempotency_key
            )
            if existing_payment is None:
                raise PaymentIdempotencyConflictError(
                    'Failed to create payment due to idempotency conflict',
                )
            return existing_payment, False

    async def get(self, payment_id: UUID) -> Payment:
        payment = await get_payment_by_id(self.session, payment_id)
        if payment is None:
            raise PaymentNotFoundError(f'Payment {payment_id} not found')
        return payment


class WebhookSender:
    def __init__(
        self,
        *,
        broker,
        timeout_seconds: float | None = None,
        max_attempts: int | None = None,
        backoff_base_seconds: float | None = None,
        client_factory=httpx.AsyncClient,
        sleep=asyncio.sleep,
    ) -> None:
        settings = get_settings()
        self._broker = broker
        if timeout_seconds is not None:
            self._timeout_seconds = timeout_seconds
        else:
            self._timeout_seconds = WEBHOOK_TIMEOUT_SECONDS
        self._max_attempts = max_attempts or settings.webhook_max_attempts
        if backoff_base_seconds is not None:
            self._backoff_base_seconds = backoff_base_seconds
        else:
            self._backoff_base_seconds = WEBHOOK_BACKOFF_BASE_SECONDS
        self._client_factory = client_factory
        self._sleep = sleep

    async def send_payment_result(self, payment: Payment) -> None:
        if not payment.webhook_url:
            return

        payload: dict[str, Any] = {
            'payment_id': str(payment.id),
            'status': payment.status.value,
            'amount': str(payment.amount),
            'currency': payment.currency,
            'processed_at': payment.processed_at.isoformat() if payment.processed_at else None,
        }

        last_error: str | None = None

        for attempt in range(1, self._max_attempts + 1):
            try:
                async with self._client_factory(timeout=self._timeout_seconds) as client:
                    response = await client.post(payment.webhook_url, json=payload)
                    response.raise_for_status()
                logger.info(
                    'Payment webhook delivered',
                    extra={
                        'payment_id': str(payment.id),
                        'webhook_url': payment.webhook_url,
                        'attempt': attempt,
                    },
                )
                return
            except Exception as exc:
                last_error = str(exc)
                logger.warning(
                    'Payment webhook delivery failed',
                    extra={
                        'payment_id': str(payment.id),
                        'webhook_url': payment.webhook_url,
                        'attempt': attempt,
                        'max_attempts': self._max_attempts,
                    },
                )
                if attempt < self._max_attempts:
                    await self._sleep(self._backoff_base_seconds**attempt)

        await self._publish_to_dlq(payment=payment, payload=payload, last_error=last_error)

    async def _publish_to_dlq(self, *, payment: Payment, payload: dict[str, Any], last_error: str | None) -> None:
        dlq_message = {
            'payment_id': str(payment.id),
            'webhook_url': payment.webhook_url,
            'payload': payload,
            'attempts': self._max_attempts,
            'last_error': last_error,
        }
        await self._broker.publish(
            dlq_message,
            queue=WEBHOOK_DLQ_QUEUE,
            persist=True,
        )
        logger.error(
            'Payment webhook moved to DLQ',
            extra={'payment_id': str(payment.id), 'queue': WEBHOOK_DLQ_QUEUE.name},
        )
