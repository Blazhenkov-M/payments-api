from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.api.api_v1.payments.router import get_payment_service
from app.database.models.payment import PaymentStatus
from app.main import app


class FakePayment:
    def __init__(self) -> None:
        self.id = uuid4()
        self.amount = Decimal('10.50')
        self.currency = 'USD'
        self.description = 'Test payment'
        self.metadata_ = {'order_id': 'order-1'}
        self.status = PaymentStatus.PENDING
        self.idempotency_key = 'idem-1'
        self.webhook_url = 'https://example.com/webhook'
        self.failure_reason = None
        self.webhook_delivered_at = None
        self.created_at = datetime.now(tz=UTC)
        self.processed_at = None


class FakePaymentService:
    def __init__(self) -> None:
        self._by_idempotency: dict[str, FakePayment] = {}

    async def create(self, payload, idempotency_key: str):
        existing = self._by_idempotency.get(idempotency_key)
        if existing is not None:
            return existing, False

        payment = FakePayment()
        payment.amount = payload.amount
        payment.currency = payload.currency.value
        payment.description = payload.description
        payment.metadata_ = payload.metadata
        payment.idempotency_key = idempotency_key
        payment.webhook_url = payload.webhook_url
        self._by_idempotency[idempotency_key] = payment
        return payment, True

    async def get(self, payment_id):
        payment = FakePayment()
        payment.id = payment_id
        return payment


@pytest.fixture(autouse=True)
def override_payment_service():
    fake = FakePaymentService()
    app.dependency_overrides[get_payment_service] = lambda: fake
    yield
    app.dependency_overrides.clear()


def test_openapi_available(client) -> None:
    response = client.get('/openapi.json')

    assert response.status_code == 200


def test_create_payment_requires_api_key(client) -> None:
    response = client.post(
        '/api/v1/payments',
        json={'amount': '10.50', 'currency': 'USD', 'description': 'Test', 'metadata': {}, 'webhook_url': None},
        headers={'Idempotency-Key': 'idem-1'},
    )

    assert response.status_code == 401


def test_create_payment_requires_idempotency_key(client) -> None:
    response = client.post(
        '/api/v1/payments',
        json={'amount': '10.50', 'currency': 'USD', 'description': 'Test', 'metadata': {}, 'webhook_url': None},
        headers={'X-API-Key': 'test-api-key'},
    )

    assert response.status_code == 400


def test_create_payment_returns_accepted_payment(client) -> None:
    response = client.post(
        '/api/v1/payments',
        json={
            'amount': '10.50',
            'currency': 'USD',
            'description': 'Test payment',
            'metadata': {'order_id': 'order-1'},
            'webhook_url': 'https://example.com/webhook',
        },
        headers={'X-API-Key': 'test-api-key', 'Idempotency-Key': 'idem-1'},
    )

    assert response.status_code == 202
    assert response.json()['idempotency_key'] == 'idem-1'
    assert response.json()['status'] == 'pending'


def test_create_payment_replay_returns_ok(client) -> None:
    body = {
        'amount': '10.50',
        'currency': 'USD',
        'description': 'Test payment',
        'metadata': {'order_id': 'order-1'},
        'webhook_url': 'https://example.com/webhook',
    }
    headers = {'X-API-Key': 'test-api-key', 'Idempotency-Key': 'idem-replay'}

    first = client.post('/api/v1/payments', json=body, headers=headers)
    assert first.status_code == 202

    second = client.post('/api/v1/payments', json=body, headers=headers)
    assert second.status_code == 200
    assert second.json()['id'] == first.json()['id']
    assert second.json()['idempotency_key'] == 'idem-replay'


def test_get_payment_returns_full_payment_info(client) -> None:
    payment_id = str(uuid4())

    response = client.get(
        f'/api/v1/payments/{payment_id}',
        headers={'X-API-Key': 'test-api-key'},
    )

    assert response.status_code == 200
    assert response.json()['id'] == payment_id
    assert response.json()['metadata'] == {'order_id': 'order-1'}
