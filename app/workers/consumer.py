from __future__ import annotations

import asyncio
import contextlib
import logging
import random
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.api.api_v1.payments.service import WebhookSender
from app.database.database import SessionLocal
from app.database.models.outbox import (
    create_outbox_event,
    list_pending_outbox_batch,
    mark_outbox_failed,
    mark_outbox_published,
)
from app.database.models.payment import (
    Payment,
    PaymentStatus,
    get_payment_for_update,
    mark_payment_webhook_delivered_if_pending,
    refresh_payment,
)
from app.messaging.producer import (
    PAYMENTS_DLQ_QUEUE,
    PAYMENTS_NEW_TOPIC,
    WEBHOOK_DLQ_QUEUE,
    WEBHOOK_SEND_TOPIC,
    get_broker,
)

logger = logging.getLogger(__name__)

OUTBOX_BATCH_SIZE = 100
OUTBOX_POLL_INTERVAL_SECONDS = 5.0
OUTBOX_MAX_PUBLISH_ATTEMPTS = 5

MAX_PROCESSING_ATTEMPTS = 3
GATEWAY_RETRY_BACKOFF_BASE_SECONDS = 1.0
_FAILURE_REASON_MAX_LEN = 8000

_PAYMENT_MESSAGE_META_ATTEMPT = '_meta_attempt'


def _payment_message_attempt(payload: dict[str, Any]) -> int:
    raw = payload.get(_PAYMENT_MESSAGE_META_ATTEMPT, 1)
    return raw if isinstance(raw, int) else int(raw)


def _strip_retry_meta(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        k: v
        for k, v in payload.items()
        if k not in (_PAYMENT_MESSAGE_META_ATTEMPT, '_attempt')
    }


def _with_meta_attempt(payload: dict[str, Any], attempt: int) -> dict[str, Any]:
    body = _strip_retry_meta(payload)
    body[_PAYMENT_MESSAGE_META_ATTEMPT] = attempt
    return body


def _truncate_failure_reason(text: str) -> str:
    if len(text) <= _FAILURE_REASON_MAX_LEN:
        return text
    return text[: _FAILURE_REASON_MAX_LEN - 3] + '...'


class OutboxPublisherWorker:
    def __init__(
        self,
        *,
        session_factory: Callable[[], AsyncSession],
        broker,
        batch_size: int,
        max_attempts: int,
    ) -> None:
        self._session_factory = session_factory
        self._broker = broker
        self._batch_size = batch_size
        self._max_attempts = max_attempts

    async def run_once(self) -> int:
        published_count = 0

        async with self._session_factory() as session:
            async with session.begin():
                events = await list_pending_outbox_batch(
                    session,
                    limit=self._batch_size,
                    max_attempts=self._max_attempts,
                )

                for event in events:
                    try:
                        await self._broker.publish(
                            event.payload,
                            routing_key=event.topic,
                            persist=True,
                        )
                    except Exception:
                        await mark_outbox_failed(session, event)
                        logger.exception(
                            'Failed to publish outbox event',
                            extra={
                                'outbox_id': str(event.id),
                                'topic': event.topic,
                                'attempts': event.attempts,
                            },
                        )
                        await asyncio.sleep(random.uniform(0.5, 1.0))
                        continue

                    await mark_outbox_published(session, event)
                    published_count += 1

        if published_count:
            logger.info('Published %s outbox events', published_count)

        return published_count


class SimulatedPaymentGateway:
    async def charge(self, payment: Payment) -> bool:
        await asyncio.sleep(random.uniform(2, 5))
        return random.random() < 0.9


class PaymentConsumerWorker:
    def __init__(
        self,
        *,
        session_factory,
        broker,
        gateway: SimulatedPaymentGateway | None = None,
        max_processing_attempts: int = MAX_PROCESSING_ATTEMPTS,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._broker = broker
        self._gateway = gateway or SimulatedPaymentGateway()
        self._max_processing_attempts = max_processing_attempts
        self._sleep = sleep if sleep is not None else asyncio.sleep

    def _parse_payment_id(self, payload: dict[str, Any]) -> UUID | str | None:
        """Return UUID if valid; None if payment_id is missing; str of raw value if invalid."""
        raw = payload.get('payment_id')
        if raw is None:
            return None
        try:
            return UUID(str(raw))
        except ValueError:
            return str(raw)

    async def _handle_invalid_payload(self, payload: dict[str, Any], parsed: str | None) -> None:
        if parsed is None:
            logger.error('Received payment message without payment_id', extra={'payload': payload})
            await self._broker.publish(
                {'reason': 'missing_payment_id', 'payload': payload},
                queue=PAYMENTS_DLQ_QUEUE,
                persist=True,
            )
            return

        logger.error('Received invalid payment_id', extra={'payment_id': parsed})
        await self._broker.publish(
            {
                'reason': 'invalid_payment_id',
                'payment_id': parsed,
                'payload': payload,
            },
            queue=PAYMENTS_DLQ_QUEUE,
            persist=True,
        )

    async def _process_with_retry(self, payload: dict[str, Any], payment_id: UUID) -> None:
        not_found = False
        skip_terminal = False
        charge_payment: Payment | None = None
        payment: Payment | None = None

        async with self._session_factory() as session:
            async with session.begin():
                payment = await get_payment_for_update(session, payment_id)
                if payment is None:
                    not_found = True
                elif payment.status in {PaymentStatus.SUCCEEDED, PaymentStatus.FAILED}:
                    skip_terminal = True
                else:
                    charge_payment = payment

        if not_found:
            logger.warning('Payment not found during consume', extra={'payment_id': str(payment_id)})
            await self._broker.publish(
                {
                    'reason': 'payment_not_found',
                    'payment_id': str(payment_id),
                    'payload': payload,
                },
                queue=PAYMENTS_DLQ_QUEUE,
                persist=True,
            )
            return

        if skip_terminal:
            assert payment is not None
            logger.info(
                'Skipping already processed payment',
                extra={'payment_id': str(payment.id), 'status': payment.status.value},
            )
            return

        assert charge_payment is not None

        try:
            is_success = await self._gateway.charge(charge_payment)
        except Exception as exc:
            attempt = _payment_message_attempt(payload)
            if attempt >= self._max_processing_attempts:
                async with self._session_factory() as session:
                    async with session.begin():
                        p = await get_payment_for_update(session, payment_id)
                        if p is None:
                            return
                        if p.status != PaymentStatus.PENDING:
                            return
                        p.status = PaymentStatus.FAILED
                        p.processed_at = datetime.now(tz=UTC)
                        p.failure_reason = _truncate_failure_reason(str(exc))
                        await refresh_payment(session, p)
                        if p.webhook_url:
                            await create_outbox_event(
                                session,
                                topic=WEBHOOK_SEND_TOPIC,
                                payload={'payment_id': str(p.id)},
                            )
                await self._broker.publish(
                    {
                        **_strip_retry_meta(payload),
                        _PAYMENT_MESSAGE_META_ATTEMPT: attempt,
                        'last_error': str(exc),
                        'attempts': attempt,
                        'dlq_reason': 'gateway_exhausted_retries',
                    },
                    queue=PAYMENTS_DLQ_QUEUE,
                    persist=True,
                )
                logger.error(
                    'Payment message moved to DLQ after %s attempts',
                    attempt,
                    extra={'payment_id': str(payment_id)},
                )
            else:
                delay = (
                    GATEWAY_RETRY_BACKOFF_BASE_SECONDS * (2**attempt)
                    + random.uniform(0, 1)
                )
                await self._sleep(delay)
                await self._broker.publish(
                    _with_meta_attempt(payload, attempt + 1),
                    routing_key=PAYMENTS_NEW_TOPIC,
                    persist=True,
                )
                logger.warning(
                    'Payment gateway failed, re-queued (attempt %s/%s)',
                    attempt,
                    self._max_processing_attempts,
                    extra={'payment_id': str(payment_id)},
                )
            return

        final_status: str | None = None
        async with self._session_factory() as session:
            async with session.begin():
                p = await get_payment_for_update(session, payment_id)
                if p is None:
                    return
                if p.status != PaymentStatus.PENDING:
                    logger.info(
                        'Skipping result apply, payment already terminal',
                        extra={'payment_id': str(payment_id), 'status': p.status.value},
                    )
                    return
                p.status = PaymentStatus.SUCCEEDED if is_success else PaymentStatus.FAILED
                p.processed_at = datetime.now(tz=UTC)
                p.failure_reason = None if is_success else 'simulated_gateway_declined'
                await refresh_payment(session, p)
                if p.webhook_url:
                    await create_outbox_event(
                        session,
                        topic=WEBHOOK_SEND_TOPIC,
                        payload={'payment_id': str(p.id)},
                    )
                final_status = p.status.value

        if final_status is not None:
            logger.info(
                'Processed payment message',
                extra={'payment_id': str(payment_id), 'status': final_status},
            )

    async def process_payment_message(self, payload: dict[str, Any]) -> None:
        parsed = self._parse_payment_id(payload)
        if not isinstance(parsed, UUID):
            await self._handle_invalid_payload(payload, parsed)
            return

        await self._process_with_retry(payload, parsed)


class WebhookConsumerWorker:
    def __init__(
        self,
        *,
        session_factory,
        webhook_sender: WebhookSender,
    ) -> None:
        self._session_factory = session_factory
        self._webhook_sender = webhook_sender

    async def process_webhook_message(self, payload: dict[str, Any]) -> None:
        payment_id_raw = payload.get('payment_id')
        if payment_id_raw is None:
            logger.error('Webhook job without payment_id', extra={'payload': payload})
            return

        try:
            payment_id = UUID(str(payment_id_raw))
        except ValueError:
            logger.error('Webhook job invalid payment_id', extra={'payment_id': payment_id_raw})
            return

        async with self._session_factory() as session:
            async with session.begin():
                payment = await get_payment_for_update(session, payment_id)

                if payment is None:
                    logger.warning('Webhook job for missing payment', extra={'payment_id': str(payment_id)})
                    return

                if not payment.webhook_url:
                    return

                if payment.webhook_delivered_at is not None:
                    logger.info(
                        'Skipping webhook delivery, already completed',
                        extra={'payment_id': str(payment_id)},
                    )
                    return

        await self._webhook_sender.send_payment_result(payment)

        async with self._session_factory() as session:
            async with session.begin():
                updated = await mark_payment_webhook_delivered_if_pending(session, payment_id)
                if not updated:
                    logger.warning(
                        'Webhook HTTP succeeded but delivery timestamp was already set',
                        extra={'payment_id': str(payment_id)},
                    )


def register_subscribers(
    broker,
    payment_worker: PaymentConsumerWorker,
    webhook_worker: WebhookConsumerWorker,
) -> None:
    @broker.subscriber(PAYMENTS_NEW_TOPIC)
    async def consume_payment(payload: dict[str, Any]) -> None:
        await payment_worker.process_payment_message(payload)

    @broker.subscriber(WEBHOOK_SEND_TOPIC)
    async def consume_webhook_job(payload: dict[str, Any]) -> None:
        await webhook_worker.process_webhook_message(payload)


async def _outbox_poll_loop(worker: OutboxPublisherWorker, interval: float) -> None:
    while True:
        await worker.run_once()
        await asyncio.sleep(interval)


async def run() -> None:
    broker = get_broker()
    await broker.connect()
    await broker.declare_queue(WEBHOOK_DLQ_QUEUE)
    await broker.declare_queue(PAYMENTS_DLQ_QUEUE)

    payment_worker = PaymentConsumerWorker(
        session_factory=SessionLocal,
        broker=broker,
    )
    webhook_worker = WebhookConsumerWorker(
        session_factory=SessionLocal,
        webhook_sender=WebhookSender(broker=broker),
    )
    register_subscribers(broker, payment_worker, webhook_worker)

    outbox_worker = OutboxPublisherWorker(
        session_factory=SessionLocal,
        broker=broker,
        batch_size=OUTBOX_BATCH_SIZE,
        max_attempts=OUTBOX_MAX_PUBLISH_ATTEMPTS,
    )

    outbox_task = asyncio.create_task(
        _outbox_poll_loop(outbox_worker, OUTBOX_POLL_INTERVAL_SECONDS)
    )

    logger.info('Consumer started: outbox poll, payments.new, webhooks.send')
    try:
        await broker.start()
    finally:
        outbox_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await outbox_task
        await broker.close()
        logger.info('Consumer stopped')


if __name__ == '__main__':
    asyncio.run(run())
