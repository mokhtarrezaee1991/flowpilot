"""Typed configuration loaded from the process environment."""

import re
from importlib.metadata import version
from ipaddress import IPv6Address
from typing import Annotated, Literal

from pydantic import Field, SecretStr, StringConstraints, ValidationError, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict, SettingsError

NonEmpty = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Timeout = Annotated[float, Field(gt=0, le=60, allow_inf_nan=False)]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="FLOWPILOT_",
        env_file=None,
        hide_input_in_errors=True,
        validate_default=True,
    )

    app_name: NonEmpty = "FlowPilot"
    app_version: NonEmpty = Field(default_factory=lambda: version("flowpilot"))
    environment: Literal["local", "test", "staging", "production"] = "local"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"

    db_host: NonEmpty = "127.0.0.1"
    db_port: int = Field(default=5432, ge=1, le=65535)
    db_name: Literal["flowpilot"] = "flowpilot"
    db_user: Literal["flowpilot_app"] = "flowpilot_app"
    db_password: SecretStr = Field(default=SecretStr("local-app-only"), repr=False)
    db_connect_timeout: int = Field(default=3, ge=2, le=60)
    db_health_timeout: Timeout = 2.0
    intake_body_timeout: Timeout = 5.0
    intake_lock_timeout_ms: int = Field(default=1000, ge=1, le=60000)
    intake_statement_timeout_ms: int = Field(default=3000, ge=1, le=60000)

    temporal_address: NonEmpty = "127.0.0.1:7233"
    temporal_namespace: NonEmpty = "default"
    temporal_task_queue: NonEmpty = "flowpilot"
    temporal_connect_timeout: Timeout = 3.0
    temporal_health_timeout: Timeout = 2.0

    @field_validator("db_host")
    @classmethod
    def validate_db_host(cls, value: str) -> str:
        if ":" in value:
            IPv6Address(value)
        elif not re.fullmatch(r"[a-zA-Z0-9_.-]+", value):
            raise ValueError("use a hostname or IP address")
        return value

    @field_validator("db_password")
    @classmethod
    def validate_db_password(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value():
            raise ValueError("a database password is required")
        return value

    @field_validator("temporal_address")
    @classmethod
    def validate_temporal_address(cls, value: str) -> str:
        match = re.fullmatch(r"(?:[a-zA-Z0-9_.-]+|\[[0-9a-fA-F:]+\]):([0-9]{1,5})", value)
        if match is None or not 1 <= int(match[1]) <= 65535:
            raise ValueError("use host:port or [IPv6]:port")
        if value.startswith("["):
            IPv6Address(value[1 : value.index("]")])
        return value


def load_settings() -> Settings:
    """Report invalid field names without echoing environment values."""
    try:
        return Settings()
    except ValidationError as error:
        fields = {
            entry["loc"][0]
            for entry in error.errors(include_input=False, include_context=False)
            if entry["loc"] and entry["loc"][0] in Settings.model_fields
        }
        detail = ", ".join(f"FLOWPILOT_{field.upper()}" for field in sorted(fields))
        raise RuntimeError(
            f"Invalid FlowPilot configuration ({detail or 'unknown field'})"
        ) from None
    except SettingsError:
        raise RuntimeError(
            "Unable to read FlowPilot configuration from environment variables"
        ) from None
