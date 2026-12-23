"""Verify incident Workflow identities on the real local Temporal service."""

import asyncio
from datetime import timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from temporalio.api.enums.v1 import EventType
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.worker import Replayer

from flowpilot.orchestration import incident_temporal
from flowpilot.orchestration.incident_temporal import (
    RPC_TIMEOUT,
    IncidentExecutionResult,
    IncidentExecutionStatus,
    IncidentTemporalAdapter,
)
from flowpilot.orchestration.incident_workflow import (
    INCIDENT_WORKFLOW_TYPE,
    FlowPilotIncidentWorkflowV1,
    IncidentWorkflowInputV1,
)
from flowpilot.orchestration.temporal import TemporalConnection
from flowpilot.orchestration.worker import worker_session
from flowpilot.settings import Settings


@pytest_asyncio.fixture
async def incident():
    settings = Settings(
        environment="test",
        temporal_address="127.0.0.1:7233",
        temporal_namespace="default",
        temporal_task_queue=f"flowpilot-incident-test-{uuid4()}",
    )
    request = IncidentWorkflowInputV1(str(uuid4()), str(uuid4()))
    connection = TemporalConnection(settings)
    try:
        await connection.check()
        client = await connection.client()
        adapter = IncidentTemporalAdapter(
            client, namespace=settings.temporal_namespace, task_queue=settings.temporal_task_queue
        )
        try:
            yield settings, client, adapter, request
        finally:
            # Clean up only the fresh synthetic execution if a test leaves it open.
            async with asyncio.timeout(10):
                handle = client.get_workflow_handle(request.workflow_id)
                try:
                    description = await handle.describe(rpc_timeout=RPC_TIMEOUT)
                    if description.status == WorkflowExecutionStatus.RUNNING:
                        await client.get_workflow_handle(
                            request.workflow_id, run_id=description.run_id
                        ).terminate("isolated integration test cleanup", rpc_timeout=RPC_TIMEOUT)
                except RPCError as error:
                    if error.status != RPCStatusCode.NOT_FOUND:
                        raise
    finally:
        await connection.close()


async def start_shell(client, adapter, request):
    start = await adapter.start(request)
    assert start.status == IncidentExecutionStatus.STARTED and start.run_id
    return client.get_workflow_handle_for(
        FlowPilotIncidentWorkflowV1.run, request.workflow_id, run_id=start.run_id
    )


async def wait_for_event(handle, event_type):
    async with asyncio.timeout(15):
        while True:
            history = await handle.fetch_history(rpc_timeout=RPC_TIMEOUT)
            if any(event.event_type == event_type for event in history.events):
                return history
            await asyncio.sleep(0.1)


async def signal_completion(handle):
    async with asyncio.timeout(5):
        await handle.signal(FlowPilotIncidentWorkflowV1.complete_shell, rpc_timeout=RPC_TIMEOUT)


async def check_duplicate_evidence(client, adapter, settings, request, run_id, *, phase):
    async with asyncio.timeout(5):
        with pytest.raises(WorkflowAlreadyStartedError) as duplicate:
            await client.start_workflow(
                FlowPilotIncidentWorkflowV1.run,
                request,
                id=request.workflow_id,
                task_queue=settings.temporal_task_queue,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
                rpc_timeout=RPC_TIMEOUT,
            )
    error = duplicate.value
    assert error.workflow_id == request.workflow_id
    assert {value for value in (error.run_id, error.first_run_id) if value} == {run_id}
    assert await adapter.start(request) == IncidentExecutionResult(
        IncidentExecutionStatus.ALREADY_STARTED, run_id
    )
    print(
        f"duplicate_phase={phase} sdk_run_id={error.run_id} sdk_first_run_id={error.first_run_id}"
    )


async def check_completion(client, adapter, request, handle, *, same_process_replacement=False):
    async with asyncio.timeout(15):
        assert await handle.result(follow_runs=False, rpc_timeout=RPC_TIMEOUT) == request
    assert (await adapter.observe(request)) == IncidentExecutionResult(
        IncidentExecutionStatus.OBSERVED, handle.run_id
    )
    assert (await adapter.verify(request, handle.run_id)) == IncidentExecutionResult(
        IncidentExecutionStatus.VERIFIED, handle.run_id
    )
    history = await handle.fetch_history(rpc_timeout=RPC_TIMEOUT)
    kinds = [event.event_type for event in history.events]
    assert kinds[0] == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
    assert kinds[-1] == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
    assert kinds.count(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) == 1
    assert EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW not in kinds
    assert EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED not in kinds
    started = history.events[0].workflow_execution_started_event_attributes
    assert started.attempt == 1
    assert started.retry_policy.maximum_attempts == 1
    assert started.original_execution_run_id == started.first_execution_run_id == handle.run_id
    assert await client.data_converter.decode(started.input.payloads) == [vars(request)]
    async with asyncio.timeout(15):
        replay = await Replayer(workflows=[FlowPilotIncidentWorkflowV1]).replay_workflow(history)
    assert replay.replay_failure is None
    print(
        f"workflow_id={handle.id} run_id={handle.run_id} "
        f"type={started.workflow_type.name} start={history.events[0].event_id} "
        f"completion={history.events[-1].event_id} "
        f"same_process_replacement={same_process_replacement} "
        "identity=verified replay=passed"
    )


@pytest.mark.asyncio
async def test_duplicate_rejected_open_and_closed_and_history_replays(incident):
    settings, client, adapter, request = incident
    async with worker_session(settings):
        handle = await start_shell(client, adapter, request)
        assert (
            await adapter.verify(request, handle.run_id)
        ).status == IncidentExecutionStatus.VERIFIED
        assert (
            await handle.describe(rpc_timeout=RPC_TIMEOUT)
        ).status == WorkflowExecutionStatus.RUNNING
        await check_duplicate_evidence(
            client, adapter, settings, request, handle.run_id, phase="running"
        )
        await signal_completion(handle)
        await check_completion(client, adapter, request, handle)
        await check_duplicate_evidence(
            client, adapter, settings, request, handle.run_id, phase="completed"
        )
        assert (await adapter.observe(request)).run_id == handle.run_id


@pytest.mark.asyncio
async def test_concurrent_starts_have_one_original_run(incident):
    settings, client, adapter, request = incident
    async with worker_session(settings):
        results = await asyncio.gather(*(adapter.start(request) for _ in range(3)))
        assert [result.status for result in results].count(IncidentExecutionStatus.STARTED) == 1
        assert [result.status for result in results].count(
            IncidentExecutionStatus.ALREADY_STARTED
        ) == 2
        (accepted,) = [
            result for result in results if result.status == IncidentExecutionStatus.STARTED
        ]
        assert accepted.run_id
        assert {result.run_id for result in results} == {accepted.run_id}
        handle = client.get_workflow_handle_for(
            FlowPilotIncidentWorkflowV1.run, request.workflow_id, run_id=accepted.run_id
        )
        await signal_completion(handle)
        await check_completion(client, adapter, request, handle)


@pytest.mark.asyncio
async def test_same_process_worker_replacement_recovers_queued_completion(incident):
    settings, client, adapter, request = incident
    async with worker_session(settings) as first_worker:
        handle = await start_shell(client, adapter, request)
        await wait_for_event(handle, EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
    assert first_worker.is_shutdown
    await signal_completion(handle)
    paused = await wait_for_event(handle, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
    assert not any(
        event.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
        for event in paused.events
    )
    async with worker_session(settings) as replacement:
        assert replacement is not first_worker
        await check_completion(client, adapter, request, handle, same_process_replacement=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("workflow_type", IncidentExecutionStatus.MISMATCH),
        ("incident_id", IncidentExecutionStatus.MISMATCH),
        ("outbox_message_id", IncidentExecutionStatus.MISMATCH),
        ("missing_input", IncidentExecutionStatus.MISSING_EVIDENCE),
        ("unreadable_input", IncidentExecutionStatus.UNREADABLE_EVIDENCE),
    ],
)
async def test_history_overrides_matching_memo(incident, case, expected):
    settings, client, adapter, request = incident
    evidence = dict(vars(request))
    if case in evidence:
        evidence[case] = str(uuid4())
    args = [b"unexpected payload"] if case == "unreadable_input" else [evidence]
    if case == "missing_input":
        args = []
    # Leave this isolated queue unpolled so malformed input cannot reach application workflow code.
    async with asyncio.timeout(5):
        handle = await client.start_workflow(
            "flowpilot.foundation.demo" if case == "workflow_type" else INCIDENT_WORKFLOW_TYPE,
            args=args,
            id=request.workflow_id,
            task_queue=settings.temporal_task_queue,
            memo=vars(request),
            rpc_timeout=RPC_TIMEOUT,
        )
    assert (await adapter.start(request)).status == IncidentExecutionStatus.ALREADY_STARTED
    observed = await adapter.observe(request)
    assert observed == IncidentExecutionResult(
        IncidentExecutionStatus.OBSERVED, handle.first_execution_run_id
    )
    assert (await adapter.verify(request, observed.run_id)).status == expected


@pytest.mark.asyncio
async def test_missing_execution_and_missing_pinned_history_are_distinct(incident):
    _, _, adapter, request = incident
    assert (await adapter.observe(request)).status == IncidentExecutionStatus.NOT_FOUND
    assert (
        await adapter.verify(request, str(uuid4()))
    ).status == IncidentExecutionStatus.MISSING_EVIDENCE


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["drop", "stall"])
async def test_live_transport_fault_does_not_imply_absence(fault, monkeypatch):
    request = IncidentWorkflowInputV1(str(uuid4()), str(uuid4()))
    gate = asyncio.Event()
    gate.set()
    connections = set()

    async def forward(source, destination, *, gated):
        while data := await source.read(65536):
            if gated:
                await gate.wait()
            destination.write(data)
            await destination.drain()

    async def proxy(reader, writer):
        upstream_reader, upstream_writer = await asyncio.open_connection("127.0.0.1", 7233)
        connections.add(writer)
        pipes = [
            asyncio.create_task(forward(reader, upstream_writer, gated=True)),
            asyncio.create_task(forward(upstream_reader, writer, gated=False)),
        ]
        try:
            await asyncio.wait(pipes, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for pipe in pipes:
                pipe.cancel()
            await asyncio.gather(*pipes, return_exceptions=True)
            upstream_writer.close()
            writer.close()

    server = await asyncio.start_server(proxy, "127.0.0.1", 0)
    address = f"127.0.0.1:{server.sockets[0].getsockname()[1]}"
    try:
        async with asyncio.timeout(5):
            client = await Client.connect(address, namespace="default")
        adapter = IncidentTemporalAdapter(client, namespace="default", task_queue="transport-test")
        run_id = str(uuid4())
        assert (
            await adapter.verify(request, run_id)
        ).status == IncidentExecutionStatus.MISSING_EVIDENCE
        if fault == "drop":
            server.close()
            await server.wait_closed()
            for writer in connections:
                writer.close()
        else:
            gate.clear()
            monkeypatch.setattr(incident_temporal, "RPC_TIMEOUT", timedelta(milliseconds=250))
        result = await adapter.verify(request, run_id)
        assert result.run_id == run_id
        if fault == "drop":
            # A severed HTTP/2 stream can surface as an ambiguous RPC error or UNAVAILABLE.
            assert result.status in {
                IncidentExecutionStatus.AMBIGUOUS,
                IncidentExecutionStatus.UNAVAILABLE,
            }
        else:
            assert result.status == IncidentExecutionStatus.TIMEOUT
        print(f"transport_fault={fault} outcome={result.status} candidate_retained=True")
    finally:
        gate.set()
        server.close()
        await server.wait_closed()
        for writer in connections:
            writer.close()
