"""Start and verify incident executions without owning dispatch or persistence."""

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum

from temporalio.api.common.v1 import WorkflowExecution
from temporalio.api.enums.v1 import EventType
from temporalio.api.history.v1 import HistoryEvent
from temporalio.api.workflowservice.v1 import GetWorkflowExecutionHistoryRequest
from temporalio.client import Client
from temporalio.common import RetryPolicy, WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.converter import WorkflowSerializationContext
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from flowpilot.orchestration.incident_workflow import (
    INCIDENT_WORKFLOW_TYPE,
    FlowPilotIncidentWorkflowV1,
    IncidentWorkflowInputV1,
    is_canonical_uuid,
)

RPC_TIMEOUT = timedelta(seconds=5)


class IncidentExecutionStatus(StrEnum):
    STARTED = "started"
    ALREADY_STARTED = "already_started"
    DUPLICATE_IDENTITY_UNCERTAIN = "duplicate_identity_uncertain"
    OBSERVED = "observed"
    VERIFIED = "verified"
    MISMATCH = "identity_mismatch"
    NOT_FOUND = "not_found"
    MISSING_EVIDENCE = "missing_evidence"
    UNREADABLE_EVIDENCE = "unreadable_evidence"
    UNAVAILABLE = "unavailable"
    TIMEOUT = "timeout"
    AMBIGUOUS = "ambiguous"


@dataclass(frozen=True)
class IncidentExecutionResult:
    status: IncidentExecutionStatus
    run_id: str | None = None


def rpc_failure(
    error: RPCError | TimeoutError, *, not_found: IncidentExecutionStatus
) -> IncidentExecutionStatus:
    if isinstance(error, TimeoutError) or error.status == RPCStatusCode.DEADLINE_EXCEEDED:
        return IncidentExecutionStatus.TIMEOUT
    if error.status == RPCStatusCode.UNAVAILABLE:
        return IncidentExecutionStatus.UNAVAILABLE
    if error.status == RPCStatusCode.NOT_FOUND:
        return not_found
    return IncidentExecutionStatus.AMBIGUOUS


class IncidentTemporalAdapter:
    """Use a connected client and expose the candidate for persistence before verification."""

    def __init__(self, client: Client, *, namespace: str, task_queue: str) -> None:
        if not namespace or client.namespace != namespace:
            raise ValueError("Incident adapter requires a client bound to the expected namespace")
        if not task_queue.strip():
            raise ValueError("Incident adapter requires a task queue")
        self._client = client
        self._namespace = namespace
        self._task_queue = task_queue

    async def start(self, request: IncidentWorkflowInputV1) -> IncidentExecutionResult:
        """Submit one SDK start call after the caller has durably authorized dispatch."""
        try:
            async with asyncio.timeout(RPC_TIMEOUT.total_seconds()):
                handle = await self._client.start_workflow(
                    FlowPilotIncidentWorkflowV1.run,
                    request,
                    id=request.workflow_id,
                    task_queue=self._task_queue,
                    id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                    id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
                    retry_policy=RetryPolicy(maximum_attempts=1),
                    memo={
                        "incident_id": request.incident_id,
                        "outbox_message_id": request.outbox_message_id,
                    },
                    rpc_timeout=RPC_TIMEOUT,
                )
        except WorkflowAlreadyStartedError as error:
            # The SDK passes through an empty protobuf run_id when the server omits it.
            reported = {
                run_id for run_id in (error.run_id, error.first_run_id) if run_id not in (None, "")
            }
            if (
                error.workflow_id != request.workflow_id
                or len(reported) > 1
                or any(not is_canonical_uuid(run_id) for run_id in reported)
            ):
                return IncidentExecutionResult(IncidentExecutionStatus.DUPLICATE_IDENTITY_UNCERTAIN)
            return IncidentExecutionResult(
                IncidentExecutionStatus.ALREADY_STARTED, next(iter(reported), None)
            )
        except (RPCError, TimeoutError) as error:
            if isinstance(error, RPCError) and error.status == RPCStatusCode.ALREADY_EXISTS:
                return IncidentExecutionResult(IncidentExecutionStatus.ALREADY_STARTED)
            return IncidentExecutionResult(
                rpc_failure(error, not_found=IncidentExecutionStatus.AMBIGUOUS)
            )
        run_id = handle.first_execution_run_id
        if (
            handle.id != request.workflow_id
            or run_id != handle.result_run_id
            or not run_id
            or not is_canonical_uuid(run_id)
        ):
            return IncidentExecutionResult(IncidentExecutionStatus.AMBIGUOUS)
        return IncidentExecutionResult(IncidentExecutionStatus.STARTED, run_id)

    async def observe(
        self, request: IncidentWorkflowInputV1, *, known_run_id: str | None = None
    ) -> IncidentExecutionResult:
        """Describe the stable ID while retaining any candidate supplied by the caller."""
        if known_run_id is not None and not is_canonical_uuid(known_run_id):
            raise ValueError("known_run_id must be a canonical UUID string")
        try:
            async with asyncio.timeout(RPC_TIMEOUT.total_seconds()):
                description = await self._client.get_workflow_handle(request.workflow_id).describe(
                    rpc_timeout=RPC_TIMEOUT
                )
        except (RPCError, TimeoutError) as error:
            return IncidentExecutionResult(
                rpc_failure(
                    error,
                    not_found=(
                        IncidentExecutionStatus.MISSING_EVIDENCE
                        if known_run_id is not None
                        else IncidentExecutionStatus.NOT_FOUND
                    ),
                ),
                known_run_id,
            )
        if description.namespace != self._namespace or description.id != request.workflow_id:
            return IncidentExecutionResult(IncidentExecutionStatus.MISMATCH, known_run_id)
        if not is_canonical_uuid(description.run_id):
            return IncidentExecutionResult(IncidentExecutionStatus.AMBIGUOUS, known_run_id)
        if known_run_id is not None and description.run_id != known_run_id:
            return IncidentExecutionResult(IncidentExecutionStatus.MISMATCH, known_run_id)
        return IncidentExecutionResult(IncidentExecutionStatus.OBSERVED, description.run_id)

    async def verify(
        self, request: IncidentWorkflowInputV1, run_id: str
    ) -> IncidentExecutionResult:
        """Verify the immutable start event of the exact candidate run."""
        if not is_canonical_uuid(run_id):
            raise ValueError("run_id must be a canonical UUID string")
        history_request = GetWorkflowExecutionHistoryRequest(
            namespace=self._namespace,
            execution=WorkflowExecution(workflow_id=request.workflow_id, run_id=run_id),
            maximum_page_size=1,
            skip_archival=True,
        )
        try:
            async with asyncio.timeout(RPC_TIMEOUT.total_seconds()):
                response = await self._client.workflow_service.get_workflow_execution_history(
                    history_request, timeout=RPC_TIMEOUT
                )
                return IncidentExecutionResult(
                    await self._verify_start_event(request, run_id, response.history.events),
                    run_id,
                )
        except (RPCError, TimeoutError) as error:
            return IncidentExecutionResult(
                rpc_failure(error, not_found=IncidentExecutionStatus.MISSING_EVIDENCE), run_id
            )

    async def _verify_start_event(
        self, request: IncidentWorkflowInputV1, run_id: str, events: Sequence[HistoryEvent]
    ) -> IncidentExecutionStatus:
        if (
            not events
            or events[0].event_id != 1
            or events[0].event_type != EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
            or not events[0].HasField("workflow_execution_started_event_attributes")
        ):
            return IncidentExecutionStatus.MISSING_EVIDENCE
        start = events[0].workflow_execution_started_event_attributes
        if not (start.workflow_id and start.workflow_type.name):
            return IncidentExecutionStatus.MISSING_EVIDENCE
        if (
            start.workflow_id != request.workflow_id
            or start.workflow_type.name != INCIDENT_WORKFLOW_TYPE
        ):
            return IncidentExecutionStatus.MISMATCH
        if not (start.original_execution_run_id and start.first_execution_run_id):
            return IncidentExecutionStatus.MISSING_EVIDENCE
        if (
            start.original_execution_run_id != run_id
            or start.first_execution_run_id != run_id
            or start.continued_execution_run_id
        ):
            return IncidentExecutionStatus.AMBIGUOUS
        if not start.input.payloads:
            return IncidentExecutionStatus.MISSING_EVIDENCE
        try:
            converter = self._client.data_converter.with_context(
                WorkflowSerializationContext(
                    namespace=self._namespace, workflow_id=request.workflow_id
                )
            )
            (payload,) = await converter.decode(start.input.payloads)
            recorded = IncidentWorkflowInputV1(**payload)
        except Exception:
            # Codec and payload errors cannot establish the identity of an observed execution.
            return IncidentExecutionStatus.UNREADABLE_EVIDENCE
        if recorded != request:
            return IncidentExecutionStatus.MISMATCH
        return IncidentExecutionStatus.VERIFIED
