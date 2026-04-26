from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    api_v1_prefix: str = '/api/v1'
    api_key: str
    database_url: str = 'postgresql+asyncpg://postgres:postgres@localhost:5432/payments'
    rabbitmq_url: str = 'amqp://guest:guest@localhost:5672/'
    webhook_max_attempts: int = 3

    model_config = SettingsConfigDict(env_file='.env', env_file_encoding='utf-8', extra='ignore')


@lru_cache
def get_settings() -> Settings:
    return Settings()
