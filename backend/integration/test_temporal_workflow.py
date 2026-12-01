"""Verify recorded workflow events and replay on the real local Temporal service."""

import asyncio
from datetime import timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowExecutionStatus
from temporalio.worker import Replayer

from flowpilot.orchestration.demo import DemoInput, DemoResult, DemoWorkflow
from flowpilot.orchestration.temporal import TemporalConnection
from flowpilot.orchestration.worker import worker_session
from flowpilot.settings import Settings

RPC_TIMEOUT = timedelta(seconds=5)


@pytest_asyncio.fixture
async def temporal():
    settings = Settings(environment="test", temporal_task_queue=f"flowpilot-foundation-{uuid4()}")
    connection = TemporalConnection(settings)
    try:
        yield settings, await connection.client()
    finally:
        await connection.close()


async def start_demo(client, settings, request):
    return await client.start_workflow(
        DemoWorkflow.run,
        request,
        id=f"flowpilot-demo-{uuid4()}",
        task_queue=settings.temporal_task_queue,
        execution_timeout=timedelta(seconds=90),
        rpc_timeout=RPC_TIMEOUT,
    )


def events_of(history, event_type):
    return [event for event in history.events if event.event_type == event_type]


async def wait_for_timer(handle):
    async with asyncio.timeout(15):
        while True:
            history = await handle.fetch_history(rpc_timeout=RPC_TIMEOUT)
            if events_of(history, EventType.EVENT_TYPE_TIMER_STARTED):
                return
            await asyncio.sleep(0.1)


async def verify_history(handle, result, *, restarted=False):
    history = await handle.fetch_history(rpc_timeout=RPC_TIMEOUT)
    (started,) = events_of(history, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED)
    (scheduled,) = events_of(history, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
    (completed,) = events_of(history, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
    (timer,) = events_of(history, EventType.EVENT_TYPE_TIMER_STARTED)
    (closed,) = events_of(history, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
    attributes = started.activity_task_started_event_attributes
    assert attributes.attempt == result.activity_attempt
    if result.activity_attempt == 2:
        assert attributes.last_failure.application_failure_info.type == "DemoTransientFailure"
    policy = scheduled.activity_task_scheduled_event_attributes
    assert policy.start_to_close_timeout.seconds == 5
    assert policy.schedule_to_close_timeout.seconds == 20
    assert policy.retry_policy.maximum_attempts == 2
    assert completed.event_id < timer.event_id < closed.event_id
    signals = events_of(history, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
    if result.outcome == "signaled":
        (signal,) = signals
        (cancelled,) = events_of(history, EventType.EVENT_TYPE_TIMER_CANCELED)
        assert signal.workflow_execution_signaled_event_attributes.signal_name == "continue_demo"
        assert timer.event_id < signal.event_id < cancelled.event_id < closed.event_id
        timer_terminal = (
            f"signal_event={signal.event_id} timer_cancelled_event={cancelled.event_id}"
        )
    else:
        assert not signals
        (fired,) = events_of(history, EventType.EVENT_TYPE_TIMER_FIRED)
        assert timer.event_id < fired.event_id < closed.event_id
        timer_terminal = f"timer_fired_event={fired.event_id}"
    async with asyncio.timeout(15):
        replay = await Replayer(workflows=[DemoWorkflow]).replay_workflow(history)
    assert replay.replay_failure is None
    failure_type = attributes.last_failure.application_failure_info.type or "none"
    print(
        f"workflow_id={handle.id} run_id={handle.first_execution_run_id} "
        f"outcome={result.outcome} activity_attempt={attributes.attempt} "
        f"last_failure={failure_type} timer_started_event={timer.event_id} "
        f"{timer_terminal} completion_event={closed.event_id} restarted={restarted} replay=passed"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fail_first", "send_signal", "expected"),
    [
        (False, True, DemoResult("signaled", 1)),
        (True, True, DemoResult("signaled", 2)),
        (False, False, DemoResult("timed_out", 1)),
    ],
    ids=["success", "transient-retry", "timeout"],
)
async def test_demo_execution(temporal, fail_first, send_signal, expected):
    settings, client = temporal
    async with worker_session(settings):
        handle = await start_demo(client, settings, DemoInput(30 if send_signal else 2, fail_first))
        if send_signal:
            await wait_for_timer(handle)
            await handle.signal(DemoWorkflow.continue_demo, rpc_timeout=RPC_TIMEOUT)
        async with asyncio.timeout(25):
            assert await handle.result(rpc_timeout=timedelta(seconds=25)) == expected
    await verify_history(handle, expected)


@pytest.mark.asyncio
async def test_worker_shutdown_and_resume(temporal):
    settings, client = temporal
    async with worker_session(settings) as first_worker:
        handle = await start_demo(client, settings, DemoInput(wait_seconds=45))
        await wait_for_timer(handle)
    assert first_worker.is_shutdown

    await handle.signal(DemoWorkflow.continue_demo, rpc_timeout=RPC_TIMEOUT)
    paused = await handle.describe(rpc_timeout=RPC_TIMEOUT)
    assert paused.status == WorkflowExecutionStatus.RUNNING
    history = await handle.fetch_history(rpc_timeout=RPC_TIMEOUT)
    (signal,) = events_of(history, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
    assert not events_of(history, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
    print(
        f"workflow_id={handle.id} first_worker_shutdown=True "
        f"signal_without_worker={signal.event_id}"
    )

    async with worker_session(settings) as next_worker:
        assert next_worker is not first_worker
        async with asyncio.timeout(15):
            result = await handle.result(rpc_timeout=timedelta(seconds=15))
    assert next_worker.is_shutdown
    assert result == DemoResult("signaled", 1)
    await verify_history(handle, result, restarted=True)
