"""FastAPI application factory and resource lifecycle."""

import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from http import HTTPStatus

from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from flowpilot.api.health import router
from flowpilot.api.logging import log_event, logger
from flowpilot.api.monitoring import router as monitoring_router
from flowpilot.orchestration.temporal import TemporalConnection
from flowpilot.persistence.database import Database
from flowpilot.settings import Settings, load_settings

PROTOCOL_HEADERS = {
    401: {"www-authenticate"},
    405: {"allow"},
    429: {"retry-after"},
    503: {"retry-after"},
}


def error_response(
    status: int, code: str, message: str, *, headers: Mapping[str, str] | None = None
) -> JSONResponse:
    return JSONResponse(
        status_code=status, content={"error": {"code": code, "message": message}}, headers=headers
    )


def create_app(
    settings: Settings | None = None,
    *,
    database_factory: Callable[[Settings], Database] = Database,
    temporal_factory: Callable[[Settings], TemporalConnection] = TemporalConnection,
) -> FastAPI:
    config = settings if settings is not None else load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        logger.setLevel(config.log_level)
        try:
            async with AsyncExitStack() as resources:
                database = database_factory(config)
                resources.push_async_callback(database.close)
                temporal = temporal_factory(config)
                resources.push_async_callback(temporal.close)
                app.state.database = database
                app.state.temporal = temporal
                log_event(logging.INFO, "api_started", environment=config.environment)
                try:
                    yield
                finally:
                    del app.state.database
                    del app.state.temporal
                    log_event(logging.INFO, "api_stopping")
        except Exception:
            log_event(logging.ERROR, "api_lifecycle_failed")
            raise RuntimeError("FlowPilot API resource lifecycle failed") from None

    app = FastAPI(title=config.app_name, version=config.app_version, lifespan=lifespan)
    app.state.settings = config
    app.include_router(router)
    app.include_router(monitoring_router)

    @app.middleware("http")
    async def sanitize_unhandled_errors(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        try:
            return await call_next(request)
        except Exception:
            log_event(logging.ERROR, "request_failed")
            return error_response(500, "internal_error", "Internal server error")

    @app.exception_handler(RequestValidationError)
    async def invalid_request(_request: Request, _error: RequestValidationError) -> JSONResponse:
        return error_response(422, "invalid_request", "Request validation failed")

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, error: HTTPException) -> JSONResponse:
        status = error.status_code
        try:
            message = HTTPStatus(status).phrase
        except ValueError:
            message = "HTTP error"
        allowed = PROTOCOL_HEADERS.get(status, ())
        headers = {
            name: value for name, value in (error.headers or {}).items() if name.lower() in allowed
        }
        return error_response(status, "http_error", message, headers=headers)

    return app
