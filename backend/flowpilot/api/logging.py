"""Emit structured events with explicitly selected fields."""

import json
import logging

logger = logging.getLogger("uvicorn.error.flowpilot")


def log_event(level: int, event: str, **fields: str) -> None:
    logger.log(level, json.dumps({"event": event, **fields}))
