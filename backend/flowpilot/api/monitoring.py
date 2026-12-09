"""Bound and validate monitoring requests before handing them to the intake service."""

import asyncio
import json
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ValidationError
from pydantic.alias_generators import to_camel
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session
from starlette.requests import ClientDisconnect

from flowpilot.api.dependencies import get_db_session, get_settings
from flowpilot.incidents.intake import RejectedEvent, accept_event, record_rejection
from flowpilot.incidents.monitoring_event import MonitoringEventRequest
from flowpilot.settings import Settings

router = APIRouter(prefix="/v1", tags=["monitoring"])
MAX_BODY_BYTES = 8192
WIRE_FIELDS = frozenset(to_camel(name) for name in MonitoringEventRequest.model_fields)
REJECTION_MESSAGES = {
    "invalid_json": "Send an unambiguous UTF-8 JSON object",
    "invalid_event": "Request fields do not match the monitoring event contract",
    "payload_too_large": "Request body exceeds 8192 bytes",
    "unsupported_content_type": "Content-Type must be application/json",
    "body_timeout": "Request body was not received before the deadline",
    "client_disconnected": "Request ended before the body was complete",
}
REJECTION_STATUSES = {"body_timeout": 408, "client_disconnected": 400}
RETRYABLE_TIMEOUT_STATES = {"55P03", "57014"}


class MonitoringEventResponse(BaseModel):
    outcome: Literal["accepted", "duplicate"]
    incident_id: UUID = Field(serialization_alias="incidentId")
    workflow_id: str = Field(serialization_alias="workflowId")


class ErrorDetail(BaseModel):
    code: str
    message: str


class ErrorResponse(BaseModel):
    error: ErrorDetail


def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value
    return result


def reject_nonstandard_constant(_value: str) -> None:
    raise ValueError("Nonstandard JSON constant")


async def parse_event(
    request: Request, settings: Annotated[Settings, Depends(get_settings)]
) -> MonitoringEventRequest | RejectedEvent:
    media_type = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if media_type != "application/json":
        return RejectedEvent("unsupported_content_type")

    body = bytearray()
    try:
        async with asyncio.timeout(settings.intake_body_timeout):
            async for chunk in request.stream():
                if len(body) + len(chunk) > MAX_BODY_BYTES:
                    return RejectedEvent("payload_too_large")
                body.extend(chunk)
    except TimeoutError:
        return RejectedEvent("body_timeout")
    except ClientDisconnect:
        return RejectedEvent("client_disconnected")
    try:
        value = json.loads(
            body.decode("utf-8"),
            object_pairs_hook=unique_object,
            parse_constant=reject_nonstandard_constant,
        )
    except (ValueError, RecursionError):
        return RejectedEvent("invalid_json")
    if not isinstance(value, dict):
        return RejectedEvent("invalid_event")
    try:
        return MonitoringEventRequest.model_validate(value)
    except ValidationError as error:
        fields = {
            entry["loc"][0]
            for entry in error.errors(include_input=False, include_context=False)
            if entry["loc"] and entry["loc"][0] in WIRE_FIELDS
        }
        return RejectedEvent("invalid_event", tuple(sorted(fields)))


def intake_error(status: int, code: str, message: str) -> JSONResponse:
    error = ErrorResponse(error=ErrorDetail(code=code, message=message))
    return JSONResponse(status_code=status, content=error.model_dump())


@router.post(
    "/monitoring-events",
    response_model=MonitoringEventResponse,
    status_code=201,
    responses={
        200: {"model": MonitoringEventResponse, "description": "Identical delivery"},
        400: {"model": ErrorResponse, "description": "Incomplete delivery after disconnect"},
        408: {"model": ErrorResponse, "description": "Request body deadline exceeded"},
        409: {"model": ErrorResponse, "description": "Event identity conflict"},
        422: {"model": ErrorResponse, "description": "Invalid monitoring event"},
        503: {"model": ErrorResponse, "description": "Retryable database timeout"},
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": MonitoringEventRequest.model_json_schema()}},
        },
    },
)
def post_monitoring_event(
    response: Response,
    event: Annotated[MonitoringEventRequest | RejectedEvent, Depends(parse_event)],
    session: Annotated[Session, Depends(get_db_session)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> MonitoringEventResponse | JSONResponse:
    """Persist a synthetic alert and its durable Workflow start request."""
    try:
        if isinstance(event, RejectedEvent):
            record_rejection(session, event, settings)
            message = REJECTION_MESSAGES[event.reason]
            if event.fields:
                message += ": " + ", ".join(event.fields)
            return intake_error(REJECTION_STATUSES.get(event.reason, 422), event.reason, message)
        result = accept_event(session, event, settings)
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) not in RETRYABLE_TIMEOUT_STATES:
            raise
        return intake_error(
            503, "intake_db_timeout", "Database intake timed out. Retry the delivery"
        )
    if result is None:
        return intake_error(
            409, "event_identity_conflict", "Event identity was already used with different content"
        )
    if result.outcome == "duplicate":
        response.status_code = 200
    return MonitoringEventResponse(
        outcome=result.outcome, incident_id=result.incident_id, workflow_id=result.workflow_id
    )
