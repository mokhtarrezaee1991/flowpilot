"""Isolate offline tests from configuration in the caller's shell."""

import os

import pytest


@pytest.fixture(autouse=True)
def clear_flowpilot_environment(monkeypatch):
    for key in tuple(os.environ):
        if key.upper().startswith("FLOWPILOT_"):
            monkeypatch.delenv(key)
