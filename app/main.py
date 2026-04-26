from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.api.api_v1.payments.router import router as api_v1_router
from app.api.api_v1.payments.service import PaymentIdempotencyConflictError
from app.core.config import get_settings


@asynccontextmanager
async def lifespan(_: FastAPI):
    yield


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(title='payments-api', lifespan=lifespan)
    app.include_router(api_v1_router, prefix=settings.api_v1_prefix)

    @app.exception_handler(PaymentIdempotencyConflictError)
    async def idempotency_conflict_handler(
        _request: Request, exc: PaymentIdempotencyConflictError
    ) -> JSONResponse:
        return JSONResponse(status_code=409, content={'detail': str(exc)})

    @app.get('/health', tags=['health'])
    async def healthcheck() -> dict[str, str]:
        return {'status': 'ok'}

    return app


app = create_app()
