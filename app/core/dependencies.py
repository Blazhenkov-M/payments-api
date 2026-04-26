from collections.abc import AsyncIterator
import secrets

from fastapi import Header, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.database import SessionLocal
from app.core.config import Settings, get_settings


async def get_db() -> AsyncIterator[AsyncSession]:
    async with SessionLocal() as session:
        yield session


def get_app_settings() -> Settings:
    return get_settings()


def require_api_key(
    x_api_key: str | None = Header(default=None, alias='X-API-Key'),
) -> None:
    settings = get_settings()
    if x_api_key is None or not secrets.compare_digest(x_api_key, settings.api_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail='Invalid or missing X-API-Key header',
        )
