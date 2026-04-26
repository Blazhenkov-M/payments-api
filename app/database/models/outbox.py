from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import DateTime, Enum, Integer, String, func, select, text
from sqlalchemy.dialects.postgresql import JSONB, UUID as PGUUID
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from app.database.database import Base


class OutboxStatus(StrEnum):
    PENDING = 'pending'
    PUBLISHED = 'published'
    FAILED = 'failed'


class Outbox(Base):
    __tablename__ = 'outbox'
    __mapper_args__ = {'eager_defaults': True}

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    topic: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    status: Mapped[OutboxStatus] = mapped_column(
        Enum(OutboxStatus, name='outbox_status'),
        nullable=False,
        default=OutboxStatus.PENDING,
        server_default=text("'pending'"),
        index=True,
    )
    attempts: Mapped[int] = mapped_column(Integer(), nullable=False, default=0, server_default=text('0'))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), index=True)


async def create_outbox_event(session: AsyncSession, *, topic: str, payload: dict) -> Outbox:
    outbox_event = Outbox(topic=topic, payload=payload)
    session.add(outbox_event)
    await session.flush()
    await session.refresh(outbox_event)
    return outbox_event


async def list_pending_outbox_batch(
    session: AsyncSession, *, limit: int, max_attempts: int
) -> list[Outbox]:
    statement = (
        select(Outbox)
        .where(
            Outbox.status.in_([OutboxStatus.PENDING, OutboxStatus.FAILED]),
            Outbox.attempts < max_attempts,
        )
        .order_by(Outbox.created_at.asc())
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    result = await session.execute(statement)
    return list(result.scalars().all())


async def mark_outbox_published(session: AsyncSession, outbox_event: Outbox) -> Outbox:
    outbox_event.status = OutboxStatus.PUBLISHED
    await session.flush()
    return outbox_event


async def mark_outbox_failed(session: AsyncSession, outbox_event: Outbox) -> Outbox:
    outbox_event.status = OutboxStatus.FAILED
    outbox_event.attempts += 1
    await session.flush()
    return outbox_event
