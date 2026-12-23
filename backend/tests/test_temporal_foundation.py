"""Exercise the demonstration contracts and worker wiring without a server."""

import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from flowpilot.orchestration import worker
from flowpilot.orchestration.demo import DemoInput, DemoWorkflow, prepare_demo
from flowpilot.orchestration.demo_client import parser
from flowpilot.orchestration.incident_workflow import FlowPilotIncidentWorkflowV1
from flowpilot.settings import Settings


@pytest.mark.parametrize("seconds", [0, 301, True, 2.5])
def test_demo_input_bounds(seconds):
    with pytest.raises(ValueError, match="wait_seconds"):
        DemoInput(wait_seconds=seconds)


def test_demo_failure_flag_is_boolean():
    with pytest.raises(ValueError, match="fail_first_attempt"):
        DemoInput(fail_first_attempt="yes")


@pytest.mark.asyncio
async def test_activity_retries_only_the_synthetic_first_attempt():
    environment = ActivityEnvironment()
    assert await environment.run(prepare_demo, False) == 1
    with pytest.raises(ApplicationError) as error:
        await environment.run(prepare_demo, True)
    assert error.value.type == "DemoTransientFailure"
    assert not error.value.non_retryable

    environment.info = replace(environment.info, attempt=2)
    assert await environment.run(prepare_demo, True) == 2


def test_worker_uses_environment_queue_and_explicit_registration(monkeypatch):
    monkeypatch.setenv("FLOWPILOT_TEMPORAL_TASK_QUEUE", "test-foundation-queue")
    constructor = Mock()
    monkeypatch.setattr(worker, "Worker", constructor)
    client = object()
    worker.build_worker(client, Settings())
    constructor.assert_called_once_with(
        client,
        task_queue="test-foundation-queue",
        workflows=[DemoWorkflow, FlowPilotIncidentWorkflowV1],
        activities=[prepare_demo],
        graceful_shutdown_timeout=timedelta(seconds=10),
    )


@pytest.mark.asyncio
async def test_worker_session_checks_connection_and_closes_on_cancellation(monkeypatch):
    connection = AsyncMock()
    registered_worker = AsyncMock()
    monkeypatch.setattr(worker, "TemporalConnection", Mock(return_value=connection))
    monkeypatch.setattr(worker, "build_worker", Mock(return_value=registered_worker))
    entered = asyncio.Event()

    async def serve():
        async with worker.worker_session(Settings()) as instance:
            assert instance is registered_worker
            entered.set()
            await asyncio.Future()

    task = asyncio.create_task(serve())
    try:
        await asyncio.wait_for(entered.wait(), timeout=1)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    connection.check.assert_awaited_once()
    registered_worker.__aexit__.assert_awaited_once()
    connection.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_worker_closes_connection_on_startup_failure(monkeypatch):
    connection = AsyncMock()
    connection.check.side_effect = TimeoutError
    monkeypatch.setattr(worker, "TemporalConnection", Mock(return_value=connection))
    build = Mock()
    monkeypatch.setattr(worker, "build_worker", build)
    with pytest.raises(TimeoutError):
        async with worker.worker_session(Settings()):
            pytest.fail("worker should not have started")
    build.assert_not_called()
    connection.close.assert_awaited_once()


def test_cli_validates_wait_before_connecting():
    args = parser().parse_args(["start", "--wait-seconds", "42", "--fail-first-attempt"])
    assert args.wait_seconds == 42 and args.fail_first_attempt
    with pytest.raises(SystemExit) as error:
        parser().parse_args(["result", "test-id", "--wait-seconds", "0"])
    assert error.value.code == 2
