from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import DateTime, Enum, Numeric, String, Text, func, select, text, update
from sqlalchemy.dialects.postgresql import JSONB, UUID as PGUUID
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from app.database.database import Base


class PaymentStatus(StrEnum):
    PENDING = 'pending'
    SUCCEEDED = 'succeeded'
    FAILED = 'failed'


class Payment(Base):
    __tablename__ = 'payments'
    __mapper_args__ = {'eager_defaults': True}

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    description: Mapped[str | None] = mapped_column(Text(), nullable=True)
    metadata_: Mapped[dict[str, Any]] = mapped_column('metadata', JSONB, nullable=False, server_default=text("'{}'::jsonb"))
    status: Mapped[PaymentStatus] = mapped_column(
        Enum(PaymentStatus, name='payment_status'),
        nullable=False,
        default=PaymentStatus.PENDING,
        server_default=text("'pending'"),
        index=True,
    )
    idempotency_key: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    webhook_url: Mapped[str | None] = mapped_column(Text(), nullable=True)
    failure_reason: Mapped[str | None] = mapped_column(Text(), nullable=True)
    webhook_delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


async def get_payment_by_idempotency_key(session: AsyncSession, idempotency_key: str) -> Payment | None:
    result = await session.execute(select(Payment).where(Payment.idempotency_key == idempotency_key))
    return result.scalar_one_or_none()


async def create_payment(
    session: AsyncSession,
    *,
    amount: Decimal,
    currency: str,
    description: str | None,
    metadata: dict,
    idempotency_key: str,
    webhook_url: str | None,
) -> Payment:
    payment = Payment(
        amount=amount,
        currency=currency,
        description=description,
        metadata_=metadata,
        idempotency_key=idempotency_key,
        webhook_url=webhook_url,
    )
    session.add(payment)
    await session.flush()
    await session.refresh(payment)
    return payment


async def get_payment_by_id(session: AsyncSession, payment_id: UUID) -> Payment | None:
    result = await session.execute(select(Payment).where(Payment.id == payment_id))
    return result.scalar_one_or_none()


async def get_payment_for_update(session: AsyncSession, payment_id: UUID) -> Payment | None:
    result = await session.execute(select(Payment).where(Payment.id == payment_id).with_for_update())
    return result.scalar_one_or_none()


async def refresh_payment(session: AsyncSession, payment: Payment) -> Payment:
    await session.flush()
    await session.refresh(payment)
    return payment


async def mark_payment_webhook_delivered_if_pending(session: AsyncSession, payment_id: UUID) -> bool:
    stmt = (
        update(Payment)
        .where(Payment.id == payment_id, Payment.webhook_delivered_at.is_(None))
        .values(webhook_delivered_at=datetime.now(tz=UTC))
    )
    result = await session.execute(stmt)
    return (result.rowcount or 0) > 0
