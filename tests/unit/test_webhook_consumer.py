from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.database.models.payment import PaymentStatus
from app.workers.consumer import WebhookConsumerWorker


class FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class FakeSession:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def begin(self):
        return FakeTransaction()


class FakePayment:
    def __init__(self) -> None:
        self.id = uuid4()
        self.amount = Decimal('10.00')
        self.currency = 'USD'
        self.status = PaymentStatus.SUCCEEDED
        self.webhook_url = 'https://example.com/webhook'
        self.processed_at = datetime.now(tz=UTC)
        self.failure_reason = None
        self.webhook_delivered_at = None


class FakePaymentRepository:
    def __init__(self, payment: FakePayment | None) -> None:
        self._payment = payment
        self.mark_calls = 0

    async def get_for_update(self, payment_id):
        if self._payment is not None and self._payment.id == payment_id:
            return self._payment
        return None

    async def mark_webhook_delivered_if_pending(self, payment_id):
        self.mark_calls += 1
        if self._payment is None or self._payment.id != payment_id:
            return False
        if self._payment.webhook_delivered_at is not None:
            return False
        self._payment.webhook_delivered_at = datetime.now(tz=UTC)
        return True


class FakeWebhookSender:
    def __init__(self) -> None:
        self.sent: list[str] = []

    async def send_payment_result(self, payment) -> None:
        self.sent.append(str(payment.id))


@pytest.mark.asyncio
async def test_webhook_consumer_loads_payment_and_sends(monkeypatch) -> None:
    payment = FakePayment()
    sender = FakeWebhookSender()
    repo = FakePaymentRepository(payment)

    async def fake_get_payment_for_update(session, payment_id):
        return await repo.get_for_update(payment_id)

    async def fake_mark_webhook_delivered(session, payment_id):
        return await repo.mark_webhook_delivered_if_pending(payment_id)

    monkeypatch.setattr('app.workers.consumer.get_payment_for_update', fake_get_payment_for_update)
    monkeypatch.setattr(
        'app.workers.consumer.mark_payment_webhook_delivered_if_pending',
        fake_mark_webhook_delivered,
    )

    worker = WebhookConsumerWorker(
        session_factory=FakeSession,
        webhook_sender=sender,
    )

    await worker.process_webhook_message({'payment_id': str(payment.id)})

    assert sender.sent == [str(payment.id)]
    assert repo.mark_calls == 1
    assert payment.webhook_delivered_at is not None


@pytest.mark.asyncio
async def test_webhook_consumer_skips_when_no_webhook_url(monkeypatch) -> None:
    payment = FakePayment()
    payment.webhook_url = None
    sender = FakeWebhookSender()
    repo = FakePaymentRepository(payment)

    async def fake_get_payment_for_update(session, payment_id):
        return await repo.get_for_update(payment_id)

    async def fake_mark_webhook_delivered(session, payment_id):
        return await repo.mark_webhook_delivered_if_pending(payment_id)

    monkeypatch.setattr('app.workers.consumer.get_payment_for_update', fake_get_payment_for_update)
    monkeypatch.setattr(
        'app.workers.consumer.mark_payment_webhook_delivered_if_pending',
        fake_mark_webhook_delivered,
    )

    worker = WebhookConsumerWorker(
        session_factory=FakeSession,
        webhook_sender=sender,
    )

    await worker.process_webhook_message({'payment_id': str(payment.id)})

    assert sender.sent == []
    assert repo.mark_calls == 0


@pytest.mark.asyncio
async def test_webhook_consumer_skips_when_already_delivered(monkeypatch) -> None:
    payment = FakePayment()
    payment.webhook_delivered_at = datetime.now(tz=UTC)
    sender = FakeWebhookSender()
    repo = FakePaymentRepository(payment)

    async def fake_get_payment_for_update(session, payment_id):
        return await repo.get_for_update(payment_id)

    async def fake_mark_webhook_delivered(session, payment_id):
        return await repo.mark_webhook_delivered_if_pending(payment_id)

    monkeypatch.setattr('app.workers.consumer.get_payment_for_update', fake_get_payment_for_update)
    monkeypatch.setattr(
        'app.workers.consumer.mark_payment_webhook_delivered_if_pending',
        fake_mark_webhook_delivered,
    )

    worker = WebhookConsumerWorker(
        session_factory=FakeSession,
        webhook_sender=sender,
    )

    await worker.process_webhook_message({'payment_id': str(payment.id)})

    assert sender.sent == []
    assert repo.mark_calls == 0
