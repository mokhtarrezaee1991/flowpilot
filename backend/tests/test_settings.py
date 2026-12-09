"""Validate local defaults, environment overrides and safe configuration errors."""

import pytest

from flowpilot.settings import Settings, load_settings


def test_local_defaults():
    settings = load_settings()
    assert settings.app_name == "FlowPilot"
    assert settings.app_version == "0.1.0"
    assert settings.environment == "local"
    assert settings.log_level == "INFO"
    assert (settings.db_host, settings.db_port) == ("127.0.0.1", 5432)
    assert (settings.db_name, settings.db_user) == ("flowpilot", "flowpilot_app")
    assert "local-app-only" not in repr(settings)
    assert settings.temporal_address == "127.0.0.1:7233"
    assert settings.temporal_namespace == "default"
    assert settings.temporal_task_queue == "flowpilot"


def test_environment_overrides_are_typed(monkeypatch):
    monkeypatch.setenv("FLOWPILOT_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("FLOWPILOT_DB_HEALTH_TIMEOUT", "0.5")
    monkeypatch.setenv("FLOWPILOT_TEMPORAL_ADDRESS", "[::1]:7233")
    settings = Settings()
    assert settings.log_level == "DEBUG"
    assert settings.db_health_timeout == 0.5
    assert settings.temporal_address == "[::1]:7233"


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("DB_NAME", "temporal"),
        ("DB_USER", "flowpilot_bootstrap"),
        ("DB_PORT", "65536"),
        ("DB_HOST", "127.0.0.1:5432"),
        ("DB_HEALTH_TIMEOUT", "0"),
        ("DB_CONNECT_TIMEOUT", "1"),
        ("INTAKE_BODY_TIMEOUT", "0"),
        ("INTAKE_LOCK_TIMEOUT_MS", "0"),
        ("INTAKE_STATEMENT_TIMEOUT_MS", "60001"),
        ("TEMPORAL_ADDRESS", "credential-marker@server:7233"),
        ("TEMPORAL_ADDRESS", "[:::]:7233"),
        ("TEMPORAL_HEALTH_TIMEOUT", "NaN"),
        ("DB_PASSWORD", ""),
    ],
)
def test_invalid_environment_is_reported_without_value(monkeypatch, name, value):
    variable = f"FLOWPILOT_{name}"
    monkeypatch.setenv(variable, value)
    with pytest.raises(RuntimeError, match=variable) as error:
        load_settings()
    assert "credential-marker" not in str(error.value)
