"""Verify incident adapter behavior without Temporal or PostgreSQL."""

import asyncio
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from temporalio.api.common.v1 import Payload, Payloads, WorkflowExecution, WorkflowType
from temporalio.api.enums.v1 import EventType
from temporalio.api.history.v1 import History, HistoryEvent, WorkflowExecutionStartedEventAttributes
from temporalio.api.workflowservice.v1 import GetWorkflowExecutionHistoryResponse
from temporalio.common import RetryPolicy, WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.converter import DataConverter
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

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

REQUEST = IncidentWorkflowInputV1(
    "f67d5e0e-9dcf-48d0-ad33-edf1d810351a", "efc55a32-4e31-4db4-b142-e45f7e886ee4"
)
RUN_ID = "c4606fad-77ba-496b-b25b-35aa25af6295"


@pytest.fixture
def adapter():
    client = Mock(namespace="default", data_converter=DataConverter.default)
    client.start_workflow = AsyncMock()
    client.get_workflow_handle.return_value.describe = AsyncMock()
    client.workflow_service.get_workflow_execution_history = AsyncMock()
    return IncidentTemporalAdapter(client, namespace="default", task_queue="unit"), client


@pytest.mark.parametrize(
    "value",
    [
        None,
        42,
        "not-a-uuid",
        REQUEST.incident_id.upper(),
        REQUEST.incident_id.replace("-", ""),
        " " + REQUEST.incident_id,
    ],
)
@pytest.mark.parametrize("field", ["incident_id", "outbox_message_id"])
def test_contract_rejects_noncanonical_values(field, value):
    with pytest.raises(ValueError, match=field):
        IncidentWorkflowInputV1(**(vars(REQUEST) | {field: value}))


def test_adapter_rejects_wrong_namespace():
    with pytest.raises(ValueError, match="namespace"):
        IncidentTemporalAdapter(Mock(namespace="other"), namespace="default", task_queue="unit")


@pytest.mark.asyncio
async def test_start_policy_and_stable_id(adapter):
    service, client = adapter
    client.start_workflow.return_value = SimpleNamespace(
        id=REQUEST.workflow_id, first_execution_run_id=RUN_ID, result_run_id=RUN_ID
    )
    assert await service.start(REQUEST) == IncidentExecutionResult(
        IncidentExecutionStatus.STARTED, RUN_ID
    )
    client.start_workflow.assert_awaited_once_with(
        FlowPilotIncidentWorkflowV1.run,
        REQUEST,
        id=f"flowpilot-incident-{REQUEST.incident_id}",
        task_queue="unit",
        id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
        retry_policy=RetryPolicy(maximum_attempts=1),
        memo=vars(REQUEST),
        rpc_timeout=RPC_TIMEOUT,
    )
    client.start_workflow.return_value.result_run_id = str(uuid4())
    assert (await service.start(REQUEST)).status == IncidentExecutionStatus.AMBIGUOUS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("run_id", "first_run_id", "status", "candidate"),
    [
        (RUN_ID, None, IncidentExecutionStatus.ALREADY_STARTED, RUN_ID),
        (None, RUN_ID, IncidentExecutionStatus.ALREADY_STARTED, RUN_ID),
        (RUN_ID, RUN_ID, IncidentExecutionStatus.ALREADY_STARTED, RUN_ID),
        (None, None, IncidentExecutionStatus.ALREADY_STARTED, None),
        ("", None, IncidentExecutionStatus.ALREADY_STARTED, None),
        ("malformed", None, IncidentExecutionStatus.DUPLICATE_IDENTITY_UNCERTAIN, None),
        (None, "malformed", IncidentExecutionStatus.DUPLICATE_IDENTITY_UNCERTAIN, None),
        (RUN_ID, "malformed", IncidentExecutionStatus.DUPLICATE_IDENTITY_UNCERTAIN, None),
        (RUN_ID, REQUEST.incident_id, IncidentExecutionStatus.DUPLICATE_IDENTITY_UNCERTAIN, None),
    ],
)
async def test_duplicate_response_evidence(adapter, run_id, first_run_id, status, candidate):
    service, client = adapter
    client.start_workflow.side_effect = WorkflowAlreadyStartedError(
        REQUEST.workflow_id, INCIDENT_WORKFLOW_TYPE, run_id=run_id, first_run_id=first_run_id
    )
    assert await service.start(REQUEST) == IncidentExecutionResult(status, candidate)
    client.get_workflow_handle.assert_not_called()
    client.workflow_service.get_workflow_execution_history.assert_not_awaited()


@pytest.mark.asyncio
async def test_duplicate_with_wrong_workflow_id_does_not_pin_run(adapter):
    service, client = adapter
    client.start_workflow.side_effect = WorkflowAlreadyStartedError(
        "different-workflow", INCIDENT_WORKFLOW_TYPE, run_id=RUN_ID
    )
    assert await service.start(REQUEST) == IncidentExecutionResult(
        IncidentExecutionStatus.DUPLICATE_IDENTITY_UNCERTAIN
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "status"),
    [
        (RPCStatusCode.NOT_FOUND, IncidentExecutionStatus.MISSING_EVIDENCE),
        (RPCStatusCode.DEADLINE_EXCEEDED, IncidentExecutionStatus.TIMEOUT),
        (RPCStatusCode.UNAVAILABLE, IncidentExecutionStatus.UNAVAILABLE),
    ],
)
async def test_lookup_failure_preserves_duplicate_candidate(adapter, code, status):
    service, client = adapter
    client.start_workflow.side_effect = WorkflowAlreadyStartedError(
        REQUEST.workflow_id, INCIDENT_WORKFLOW_TYPE, run_id=RUN_ID
    )
    duplicate = await service.start(REQUEST)
    assert duplicate.run_id == RUN_ID
    client.get_workflow_handle.return_value.describe.side_effect = RPCError("detail", code, b"")
    assert await service.observe(REQUEST, known_run_id=duplicate.run_id) == IncidentExecutionResult(
        status, RUN_ID
    )
    client.start_workflow.assert_awaited_once()


@pytest.mark.asyncio
async def test_lookup_cannot_replace_known_candidate(adapter):
    service, client = adapter
    client.get_workflow_handle.return_value.describe.return_value = SimpleNamespace(
        namespace="default", id=REQUEST.workflow_id, run_id=RUN_ID
    )
    assert await service.observe(REQUEST, known_run_id=RUN_ID) == IncidentExecutionResult(
        IncidentExecutionStatus.OBSERVED, RUN_ID
    )
    client.get_workflow_handle.return_value.describe.return_value.run_id = REQUEST.incident_id
    assert await service.observe(REQUEST, known_run_id=RUN_ID) == IncidentExecutionResult(
        IncidentExecutionStatus.MISMATCH, RUN_ID
    )
    assert await service.observe(REQUEST) == IncidentExecutionResult(
        IncidentExecutionStatus.OBSERVED, REQUEST.incident_id
    )
    client.get_workflow_handle.assert_called_with(REQUEST.workflow_id)
    client.get_workflow_handle.return_value.describe.assert_awaited_with(rpc_timeout=RPC_TIMEOUT)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "start_status", "observe_status", "history_status"),
    [
        (RPCStatusCode.UNAVAILABLE, "unavailable", "unavailable", "unavailable"),
        (RPCStatusCode.DEADLINE_EXCEEDED, "timeout", "timeout", "timeout"),
        (RPCStatusCode.NOT_FOUND, "ambiguous", "not_found", "missing_evidence"),
        (RPCStatusCode.UNKNOWN, "ambiguous", "ambiguous", "ambiguous"),
        (RPCStatusCode.ALREADY_EXISTS, "already_started", "ambiguous", "ambiguous"),
    ],
)
async def test_rpc_error_classification(
    adapter, code, start_status, observe_status, history_status
):
    service, client = adapter
    rpc_error = RPCError("internal detail", code, b"")
    client.start_workflow.side_effect = rpc_error
    client.get_workflow_handle.return_value.describe.side_effect = rpc_error
    client.workflow_service.get_workflow_execution_history.side_effect = rpc_error
    assert (await service.start(REQUEST)).status == start_status
    assert (await service.observe(REQUEST)).status == observe_status
    assert await service.verify(REQUEST, RUN_ID) == IncidentExecutionResult(
        IncidentExecutionStatus(history_status), RUN_ID
    )


@pytest.mark.asyncio
async def test_outer_deadlines_even_when_transport_stalls(adapter, monkeypatch):
    service, client = adapter
    monkeypatch.setattr(incident_temporal, "RPC_TIMEOUT", timedelta(milliseconds=10))

    async def stall(*args, **kwargs):
        await asyncio.Future()

    client.start_workflow.side_effect = stall
    client.get_workflow_handle.return_value.describe.side_effect = stall
    client.workflow_service.get_workflow_execution_history.side_effect = stall
    assert (await service.start(REQUEST)).status == IncidentExecutionStatus.TIMEOUT
    assert (await service.observe(REQUEST)).status == IncidentExecutionStatus.TIMEOUT
    assert (await service.verify(REQUEST, RUN_ID)).status == IncidentExecutionStatus.TIMEOUT


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mutation", "expected"),
    [
        ("valid", "verified"),
        ("workflow_type", "identity_mismatch"),
        ("workflow_id", "identity_mismatch"),
        ("incident_id", "identity_mismatch"),
        ("outbox_message_id", "identity_mismatch"),
        ("first_execution_run_id", "ambiguous"),
        ("original_execution_run_id", "ambiguous"),
        ("continued_execution_run_id", "ambiguous"),
        ("missing_event", "missing_evidence"),
        ("missing_input", "missing_evidence"),
        ("missing_run_id", "missing_evidence"),
        ("unreadable_input", "unreadable_evidence"),
        ("unknown_field", "unreadable_evidence"),
    ],
)
async def test_pinned_history_identity(adapter, mutation, expected):
    service, client = adapter
    data = dict(vars(REQUEST))
    if mutation in data:
        data[mutation] = str(uuid4())
    if mutation == "unknown_field":
        data["unexpected"] = True
    payloads = await client.data_converter.encode([data])
    start = WorkflowExecutionStartedEventAttributes(
        workflow_id=REQUEST.workflow_id,
        workflow_type=WorkflowType(name=INCIDENT_WORKFLOW_TYPE),
        first_execution_run_id=RUN_ID,
        original_execution_run_id=RUN_ID,
        input=Payloads(payloads=payloads),
    )
    if mutation in {
        "first_execution_run_id",
        "original_execution_run_id",
        "continued_execution_run_id",
        "workflow_id",
    }:
        setattr(start, mutation, str(uuid4()))
    if mutation == "workflow_type":
        start.workflow_type.name = "DifferentWorkflow"
    if mutation == "unreadable_input":
        start.ClearField("input")
        start.input.payloads.append(Payload(data=b"malformed"))
    if mutation == "missing_input":
        start.ClearField("input")
    if mutation == "missing_run_id":
        start.ClearField("first_execution_run_id")
    event = HistoryEvent(
        event_id=1,
        event_type=EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        workflow_execution_started_event_attributes=start,
    )
    rpc = client.workflow_service.get_workflow_execution_history
    rpc.return_value = GetWorkflowExecutionHistoryResponse(
        history=History(events=[] if mutation == "missing_event" else [event])
    )
    assert await service.verify(REQUEST, RUN_ID) == IncidentExecutionResult(
        IncidentExecutionStatus(expected), RUN_ID
    )
    (history_request,) = rpc.await_args.args
    assert rpc.await_args.kwargs == {"timeout": RPC_TIMEOUT}
    assert history_request.namespace == "default"
    assert history_request.execution == WorkflowExecution(
        workflow_id=REQUEST.workflow_id, run_id=RUN_ID
    )
    assert history_request.maximum_page_size == 1
