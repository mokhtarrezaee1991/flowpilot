"""Replay-safe contract and shell for the incident workflow."""

from dataclasses import dataclass
from uuid import UUID

from temporalio import workflow

INCIDENT_WORKFLOW_TYPE = "FlowPilotIncidentWorkflowV1"


def is_canonical_uuid(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return str(UUID(value)) == value
    except ValueError:
        return False


@dataclass(frozen=True)
class IncidentWorkflowInputV1:
    incident_id: str
    outbox_message_id: str

    def __post_init__(self) -> None:
        if not is_canonical_uuid(self.incident_id):
            raise ValueError("incident_id must be a canonical UUID string")
        if not is_canonical_uuid(self.outbox_message_id):
            raise ValueError("outbox_message_id must be a canonical UUID string")

    @property
    def workflow_id(self) -> str:
        return f"flowpilot-incident-{self.incident_id}"


@workflow.defn(name=INCIDENT_WORKFLOW_TYPE)
class FlowPilotIncidentWorkflowV1:
    def __init__(self) -> None:
        self._completed = False

    @workflow.run
    async def run(self, request: IncidentWorkflowInputV1) -> IncidentWorkflowInputV1:
        await workflow.wait_condition(lambda: self._completed)
        return request

    @workflow.signal
    def complete_shell(self) -> None:
        self._completed = True
