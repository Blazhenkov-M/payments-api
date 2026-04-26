from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.database.models.payment import PaymentStatus
from app.messaging.producer import PAYMENTS_NEW_TOPIC, WEBHOOK_SEND_TOPIC
from app.workers.consumer import PaymentConsumerWorker


async def _no_delay_sleep(_seconds: float) -> None:
    return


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
    def __init__(self, *, status: PaymentStatus = PaymentStatus.PENDING, webhook_url: str | None = 'https://example.com/webhook') -> None:
        self.id = uuid4()
        self.amount = Decimal('12.34')
        self.currency = 'USD'
        self.description = 'Payment'
        self.metadata_ = {}
        self.status = status
        self.idempotency_key = 'idem-1'
        self.webhook_url = webhook_url
        self.failure_reason = None
        self.webhook_delivered_at = None
        self.created_at = datetime.now(tz=UTC)
        self.processed_at = None


class FakePaymentRepository:
    def __init__(self, payment) -> None:
        self.payment = payment
        self.saved = False

    async def get_for_update(self, payment_id):
        if self.payment is not None and self.payment.id == payment_id:
            return self.payment
        return None

    async def save(self, payment):
        self.saved = True
        return payment


class FakeOutboxRepository:
    def __init__(self) -> None:
        self.created: list[tuple[str, dict]] = []

    async def create(self, *, topic: str, payload: dict):
        self.created.append((topic, payload))
        return None


class FakeGateway:
    def __init__(self, result: bool = True, *, should_raise: bool = False) -> None:
        self.result = result
        self.should_raise = should_raise
        self.calls = 0

    async def charge(self, payment):
        self.calls += 1
        if self.should_raise:
            raise RuntimeError('gateway unavailable')
        return self.result


class FakeBroker:
    def __init__(self) -> None:
        self.published: list[tuple[str | None, dict]] = []

    async def publish(self, message, queue=None, routing_key=None, persist=True) -> None:
        destination = queue.name if queue else routing_key
        self.published.append((destination, message))


@pytest.fixture
def fake_outbox() -> FakeOutboxRepository:
    return FakeOutboxRepository()


@pytest.mark.asyncio
async def test_payment_consumer_marks_payment_succeeded_and_enqueues_webhook_outbox(
    monkeypatch, fake_outbox: FakeOutboxRepository
) -> None:
    payment = FakePayment()
    repository = FakePaymentRepository(payment)
    gateway = FakeGateway(result=True)
    broker = FakeBroker()

    async def fake_get_payment_for_update(session, payment_id):
        return await repository.get_for_update(payment_id)

    async def fake_refresh_payment(session, p):
        return await repository.save(p)

    async def fake_create_outbox_event(session, *, topic, payload):
        return await fake_outbox.create(topic=topic, payload=payload)

    monkeypatch.setattr('app.workers.consumer.get_payment_for_update', fake_get_payment_for_update)
    monkeypatch.setattr('app.workers.consumer.refresh_payment', fake_refresh_payment)
    monkeypatch.setattr('app.workers.consumer.create_outbox_event', fake_create_outbox_event)

    worker = PaymentConsumerWorker(
        session_factory=FakeSession,
        gateway=gateway,
        broker=broker,
        sleep=_no_delay_sleep,
    )

    await worker.process_payment_message({'payment_id': str(payment.id)})

    assert gateway.calls == 1
    assert repository.saved is True
    assert payment.status == PaymentStatus.SUCCEEDED
    assert payment.processed_at is not None
    assert payment.failure_reason is None
    assert fake_outbox.created == [(WEBHOOK_SEND_TOPIC, {'payment_id': str(payment.id)})]


@pytest.mark.asyncio
async def test_payment_consumer_skips_webhook_outbox_without_url(monkeypatch, fake_outbox: FakeOutboxRepository) -> None:
    payment = FakePayment(webhook_url=None)
    repository = FakePaymentRepository(payment)
    gateway = FakeGateway(result=True)
    broker = FakeBroker()

    async def fake_get_payment_for_update(session, payment_id):
        return await repository.get_for_update(payment_id)

    async def fake_refresh_payment(session, p):
        return await repository.save(p)

    async def fake_create_outbox_event(session, *, topic, payload):
        return await fake_outbox.create(topic=topic, payload=payload)

    monkeypatch.setattr('app.workers.consumer.get_payment_for_update', fake_get_payment_for_update)
    monkeypatch.setattr('app.workers.consumer.refresh_payment', fake_refresh_payment)
    monkeypatch.setattr('app.workers.consumer.create_outbox_event', fake_create_outbox_event)

    worker = PaymentConsumerWorker(
        session_factory=FakeSession,
        gateway=gateway,
        broker=broker,
        sleep=_no_delay_sleep,
    )

    await worker.process_payment_message({'payment_id': str(payment.id)})

    assert fake_outbox.created == []


@pytest.mark.asyncio
async def test_payment_consumer_is_idempotent_for_terminal_payment(monkeypatch, fake_outbox: FakeOutboxRepository) -> None:
    payment = FakePayment(status=PaymentStatus.FAILED)
    repository = FakePaymentRepository(payment)
    gateway = FakeGateway(result=True)
    broker = FakeBroker()

    async def fake_get_payment_for_update(session, payment_id):
        return await repository.get_for_update(payment_id)

    async def fake_refresh_payment(session, p):
        return await repository.save(p)

    async def fake_create_outbox_event(session, *, topic, payload):
        return await fake_outbox.create(topic=topic, payload=payload)

    monkeypatch.setattr('app.workers.consumer.get_payment_for_update', fake_get_payment_for_update)
    monkeypatch.setattr('app.workers.consumer.refresh_payment', fake_refresh_payment)
    monkeypatch.setattr('app.workers.consumer.create_outbox_event', fake_create_outbox_event)

    worker = PaymentConsumerWorker(
        session_factory=FakeSession,
        gateway=gateway,
        broker=broker,
        sleep=_no_delay_sleep,
    )

    await worker.process_payment_message({'payment_id': str(payment.id)})

    assert gateway.calls == 0
    assert repository.saved is False
    assert fake_outbox.created == []


@pytest.mark.asyncio
async def test_payment_consumer_requeues_on_gateway_error(monkeypatch, fake_outbox: FakeOutboxRepository) -> None:
    payment = FakePayment()
    repository = FakePaymentRepository(payment)
    gateway = FakeGateway(should_raise=True)
    broker = FakeBroker()

    async def fake_get_payment_for_update(session, payment_id):
        return await repository.get_for_update(payment_id)

    async def fake_refresh_payment(session, p):
        return await repository.save(p)

    async def fake_create_outbox_event(session, *, topic, payload):
        return await fake_outbox.create(topic=topic, payload=payload)

    monkeypatch.setattr('app.workers.consumer.get_payment_for_update', fake_get_payment_for_update)
    monkeypatch.setattr('app.workers.consumer.refresh_payment', fake_refresh_payment)
    monkeypatch.setattr('app.workers.consumer.create_outbox_event', fake_create_outbox_event)

    worker = PaymentConsumerWorker(
        session_factory=FakeSession,
        gateway=gateway,
        broker=broker,
        max_processing_attempts=3,
        sleep=_no_delay_sleep,
    )

    await worker.process_payment_message({'payment_id': str(payment.id)})

    assert gateway.calls == 1
    assert repository.saved is False
    assert len(broker.published) == 1
    destination, message = broker.published[0]
    assert destination == PAYMENTS_NEW_TOPIC
    assert message['_meta_attempt'] == 2
    assert fake_outbox.created == []


@pytest.mark.asyncio
async def test_payment_consumer_sends_to_dlq_after_max_attempts(monkeypatch, fake_outbox: FakeOutboxRepository) -> None:
    payment = FakePayment()
    repository = FakePaymentRepository(payment)
    gateway = FakeGateway(should_raise=True)
    broker = FakeBroker()

    async def fake_get_payment_for_update(session, payment_id):
        return await repository.get_for_update(payment_id)

    async def fake_refresh_payment(session, p):
        return await repository.save(p)

    async def fake_create_outbox_event(session, *, topic, payload):
        return await fake_outbox.create(topic=topic, payload=payload)

    monkeypatch.setattr('app.workers.consumer.get_payment_for_update', fake_get_payment_for_update)
    monkeypatch.setattr('app.workers.consumer.refresh_payment', fake_refresh_payment)
    monkeypatch.setattr('app.workers.consumer.create_outbox_event', fake_create_outbox_event)

    worker = PaymentConsumerWorker(
        session_factory=FakeSession,
        gateway=gateway,
        broker=broker,
        max_processing_attempts=3,
        sleep=_no_delay_sleep,
    )

    await worker.process_payment_message({'payment_id': str(payment.id), '_meta_attempt': 3})

    assert gateway.calls == 1
    assert repository.saved is True
    assert payment.status == PaymentStatus.FAILED
    assert payment.processed_at is not None
    assert payment.failure_reason == 'gateway unavailable'
    assert len(broker.published) == 1
    destination, message = broker.published[0]
    assert destination == 'payments.dlq'
    assert message['attempts'] == 3
    assert 'last_error' in message
    assert message.get('dlq_reason') == 'gateway_exhausted_retries'
    assert fake_outbox.created == [(WEBHOOK_SEND_TOPIC, {'payment_id': str(payment.id)})]


@pytest.mark.asyncio
async def test_payment_consumer_sends_missing_payment_id_to_dlq(fake_outbox: FakeOutboxRepository) -> None:
    broker = FakeBroker()
    worker = PaymentConsumerWorker(
        session_factory=FakeSession,
        gateway=FakeGateway(),
        broker=broker,
        sleep=_no_delay_sleep,
    )

    await worker.process_payment_message({'amount': '1'})

    assert len(broker.published) == 1
    destination, message = broker.published[0]
    assert destination == 'payments.dlq'
    assert message['reason'] == 'missing_payment_id'
    assert fake_outbox.created == []


@pytest.mark.asyncio
async def test_payment_consumer_sends_invalid_payment_id_to_dlq(fake_outbox: FakeOutboxRepository) -> None:
    broker = FakeBroker()
    worker = PaymentConsumerWorker(
        session_factory=FakeSession,
        gateway=FakeGateway(),
        broker=broker,
        sleep=_no_delay_sleep,
    )

    await worker.process_payment_message({'payment_id': 'not-a-uuid'})

    assert len(broker.published) == 1
    destination, message = broker.published[0]
    assert destination == 'payments.dlq'
    assert message['reason'] == 'invalid_payment_id'
    assert fake_outbox.created == []
