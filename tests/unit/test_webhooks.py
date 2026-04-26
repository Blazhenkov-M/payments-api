from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.api.api_v1.payments.service import WebhookSender
from app.database.models.payment import PaymentStatus
from app.messaging.producer import WEBHOOK_DLQ_QUEUE


class FakePayment:
    def __init__(self) -> None:
        self.id = uuid4()
        self.amount = Decimal('10.00')
        self.currency = 'USD'
        self.status = PaymentStatus.SUCCEEDED
        self.webhook_url = 'https://example.com/webhook'
        self.processed_at = datetime.now(tz=UTC)


class FakeResponse:
    def __init__(self, should_fail: bool) -> None:
        self.should_fail = should_fail

    def raise_for_status(self) -> None:
        if self.should_fail:
            raise RuntimeError('webhook failed')


class FakeClient:
    def __init__(self, outcomes: list[bool]) -> None:
        self._outcomes = outcomes

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def post(self, url: str, json: dict):
        should_fail = self._outcomes.pop(0)
        return FakeResponse(should_fail=should_fail)


class FakeBroker:
    def __init__(self) -> None:
        self.messages: list[tuple[str, dict]] = []

    async def publish(self, message, queue, persist: bool = True) -> None:
        self.messages.append((queue.name, message))


class SleepRecorder:
    def __init__(self) -> None:
        self.values: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.values.append(seconds)


@pytest.mark.asyncio
async def test_webhook_sender_retries_and_succeeds_before_dlq() -> None:
    payment = FakePayment()
    broker = FakeBroker()
    sleep_recorder = SleepRecorder()
    outcomes = [True, False]

    sender = WebhookSender(
        broker=broker,
        max_attempts=3,
        backoff_base_seconds=2.0,
        client_factory=lambda **kwargs: FakeClient(outcomes),
        sleep=sleep_recorder,
    )

    await sender.send_payment_result(payment)

    assert sleep_recorder.values == [2.0]
    assert broker.messages == []


@pytest.mark.asyncio
async def test_webhook_sender_moves_message_to_dlq_after_three_failures() -> None:
    payment = FakePayment()
    broker = FakeBroker()
    sleep_recorder = SleepRecorder()
    outcomes = [True, True, True]

    sender = WebhookSender(
        broker=broker,
        max_attempts=3,
        backoff_base_seconds=2.0,
        client_factory=lambda **kwargs: FakeClient(outcomes),
        sleep=sleep_recorder,
    )

    await sender.send_payment_result(payment)

    assert sleep_recorder.values == [2.0, 4.0]
    assert len(broker.messages) == 1
    queue_name, message = broker.messages[0]
    assert queue_name == WEBHOOK_DLQ_QUEUE.name
    assert message['payment_id'] == str(payment.id)
    assert message['attempts'] == 3
