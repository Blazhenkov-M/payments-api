from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.workers.consumer import OutboxPublisherWorker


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


class FakeBroker:
    def __init__(self, fail_on_topic: str | None = None) -> None:
        self.fail_on_topic = fail_on_topic
        self.published: list[tuple[str, dict]] = []

    async def publish(self, payload, routing_key: str, persist: bool = True) -> None:
        if routing_key == self.fail_on_topic:
            raise RuntimeError('publish failed')
        self.published.append((routing_key, payload))


class FakeOutboxState:
    def __init__(self, events) -> None:
        self.events = events
        self.published_ids: list[str] = []
        self.failed_ids: list[str] = []

    async def get_pending_batch(self, *, limit: int, max_attempts: int):
        return self.events[:limit]

    async def mark_published(self, outbox_event):
        self.published_ids.append(str(outbox_event.id))
        outbox_event.status = 'published'
        return outbox_event

    async def mark_failed(self, outbox_event):
        self.failed_ids.append(str(outbox_event.id))
        outbox_event.attempts += 1
        outbox_event.status = 'failed'
        return outbox_event


@pytest.mark.asyncio
async def test_outbox_worker_publishes_batch(monkeypatch) -> None:
    events = [
        SimpleNamespace(id=uuid4(), topic='payment.created', payload={'payment_id': '1'}, attempts=0),
        SimpleNamespace(id=uuid4(), topic='payment.updated', payload={'payment_id': '2'}, attempts=0),
    ]
    state = FakeOutboxState(events)

    async def fake_list_pending(session, *, limit, max_attempts):
        return await state.get_pending_batch(limit=limit, max_attempts=max_attempts)

    async def fake_mark_published(session, outbox_event):
        return await state.mark_published(outbox_event)

    async def fake_mark_failed(session, outbox_event):
        return await state.mark_failed(outbox_event)

    monkeypatch.setattr('app.workers.consumer.list_pending_outbox_batch', fake_list_pending)
    monkeypatch.setattr('app.workers.consumer.mark_outbox_published', fake_mark_published)
    monkeypatch.setattr('app.workers.consumer.mark_outbox_failed', fake_mark_failed)

    worker = OutboxPublisherWorker(
        session_factory=FakeSession,
        broker=FakeBroker(),
        batch_size=100,
        max_attempts=5,
    )

    published_count = await worker.run_once()

    assert published_count == 2
    assert len(state.published_ids) == 2
    assert state.failed_ids == []


@pytest.mark.asyncio
async def test_outbox_worker_marks_event_failed_on_publish_error(monkeypatch) -> None:
    events = [
        SimpleNamespace(id=uuid4(), topic='payment.created', payload={'payment_id': '1'}, attempts=0),
        SimpleNamespace(id=uuid4(), topic='payment.failed', payload={'payment_id': '2'}, attempts=0),
    ]
    state = FakeOutboxState(events)

    async def fake_list_pending(session, *, limit, max_attempts):
        return await state.get_pending_batch(limit=limit, max_attempts=max_attempts)

    async def fake_mark_published(session, outbox_event):
        return await state.mark_published(outbox_event)

    async def fake_mark_failed(session, outbox_event):
        return await state.mark_failed(outbox_event)

    monkeypatch.setattr('app.workers.consumer.list_pending_outbox_batch', fake_list_pending)
    monkeypatch.setattr('app.workers.consumer.mark_outbox_published', fake_mark_published)
    monkeypatch.setattr('app.workers.consumer.mark_outbox_failed', fake_mark_failed)

    worker = OutboxPublisherWorker(
        session_factory=FakeSession,
        broker=FakeBroker(fail_on_topic='payment.failed'),
        batch_size=100,
        max_attempts=5,
    )

    published_count = await worker.run_once()

    assert published_count == 1
    assert len(state.published_ids) == 1
    assert len(state.failed_ids) == 1
    assert events[1].attempts == 1
