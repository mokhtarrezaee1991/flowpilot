"""Run the dedicated FlowPilot Temporal Worker process."""

import asyncio
import json
import logging
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

from temporalio.client import Client
from temporalio.worker import Worker

from flowpilot.orchestration.demo import DemoWorkflow, prepare_demo
from flowpilot.orchestration.incident_workflow import FlowPilotIncidentWorkflowV1
from flowpilot.orchestration.temporal import TemporalConnection
from flowpilot.settings import Settings, load_settings

logger = logging.getLogger("flowpilot.orchestration.worker")


def build_worker(client: Client, settings: Settings) -> Worker:
    return Worker(
        client,
        task_queue=settings.temporal_task_queue,
        workflows=[DemoWorkflow, FlowPilotIncidentWorkflowV1],
        activities=[prepare_demo],
        graceful_shutdown_timeout=timedelta(seconds=10),
    )


@asynccontextmanager
async def worker_session(settings: Settings) -> AsyncIterator[Worker]:
    connection = TemporalConnection(settings)
    try:
        await connection.check()
        worker = build_worker(await connection.client(), settings)
        async with worker:
            yield worker
    finally:
        await connection.close()


async def run_worker(settings: Settings) -> None:
    logger.info(
        json.dumps(
            {
                "event": "temporal_worker_starting",
                "namespace": settings.temporal_namespace,
                "task_queue": settings.temporal_task_queue,
            }
        )
    )
    async with worker_session(settings):
        # asyncio.run handles Ctrl+C by cancelling this task, which exits the Worker context.
        await asyncio.Future()


def main() -> int:
    try:
        settings = load_settings()
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        return 2
    logging.basicConfig(level=settings.log_level, format="%(message)s")
    try:
        asyncio.run(run_worker(settings))
    except KeyboardInterrupt:
        logger.info(json.dumps({"event": "temporal_worker_stopped"}))
        return 0
    except Exception as error:
        logger.error(
            json.dumps({"event": "temporal_worker_failed", "error_type": type(error).__name__})
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
