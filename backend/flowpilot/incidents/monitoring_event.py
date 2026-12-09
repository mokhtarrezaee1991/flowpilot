"""Monitoring event wire contract and stable fingerprint."""

import hashlib
import json
import re
import unicodedata
from datetime import UTC, datetime
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, field_validator
from pydantic.alias_generators import to_camel

Identifier = Annotated[
    str, StringConstraints(max_length=128, pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
]
FINGERPRINT_PREFIX = b"flowpilot.monitoring-event.v1\n"
TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)


class MonitoringEventRequest(BaseModel):
    model_config = ConfigDict(
        alias_generator=to_camel,
        extra="forbid",
        strict=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    run_id: Identifier
    source_id: Literal["monitor-sim"]
    event_id: Identifier
    asset_id: Literal["app-01"]
    kind: Literal["APPLICATION_UNAVAILABLE"]
    occurred_at: AwareDatetime
    symptom: Annotated[str, Field(min_length=1, max_length=512)]

    @field_validator("occurred_at", mode="before")
    @classmethod
    def normalize_timestamp(cls, value: object) -> datetime:
        if not isinstance(value, str) or not TIMESTAMP.fullmatch(value) or value.endswith("-00:00"):
            raise ValueError("use a timestamp with Z or a known offset and up to six decimals")
        try:
            return datetime.fromisoformat(value).astimezone(UTC)
        except (OverflowError, ValueError):
            raise ValueError("timestamp is outside the supported UTC range") from None

    @field_validator("symptom")
    @classmethod
    def normalize_symptom(cls, value: str) -> str:
        if not value.strip() or any(unicodedata.category(char) in {"Cc", "Cs"} for char in value):
            raise ValueError("use nonblank text without control characters or unpaired surrogates")
        normalized = unicodedata.normalize("NFC", value)
        if len(normalized) > 512:
            raise ValueError("normalized text exceeds 512 characters")
        return normalized


def event_fingerprint(event: MonitoringEventRequest) -> str:
    fields = event.model_dump(by_alias=True)
    fields["occurredAt"] = event.occurred_at.isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )
    canonical = json.dumps(fields, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(FINGERPRINT_PREFIX + canonical.encode("utf-8")).hexdigest()
