"""Verify the running local Compose stack from the host Python environment."""

from datetime import timedelta

import httpx
import psycopg
import pytest
from temporalio.api.workflowservice.v1 import (
    DescribeNamespaceRequest,
    ListWorkflowExecutionsRequest,
)
from temporalio.client import Client


@pytest.mark.parametrize(
    ("database", "role", "password", "blocked_databases"),
    [
        ("flowpilot", "flowpilot_app", "local-app-only", ("temporal", "temporal_visibility")),
        ("temporal", "flowpilot_temporal", "local-temporal-only", ("flowpilot",)),
        ("temporal_visibility", "flowpilot_temporal", "local-temporal-only", ("flowpilot",)),
    ],
)
def test_postgres_database_and_role_scope(database, role, password, blocked_databases):
    with psycopg.connect(
        host="127.0.0.1",
        port=5432,
        dbname=database,
        user=role,
        password=password,
        sslmode="disable",
        connect_timeout=5,
    ) as connection:
        identity = connection.execute(
            "SELECT current_database(), current_user, rolsuper, rolcreatedb, rolcreaterole "
            "FROM pg_roles WHERE rolname = current_user"
        ).fetchone()
        assert identity == (database, role, False, False, False)

        for blocked in blocked_databases:
            row = connection.execute(
                "SELECT has_database_privilege(current_user, %s, 'CONNECT')",
                (blocked,),
            ).fetchone()
            assert row == (False,)


@pytest.mark.asyncio
async def test_temporal_namespace_and_visibility():
    timeout = timedelta(seconds=5)
    client = await Client.connect("127.0.0.1:7233", namespace="default", connect_timeout=timeout)
    namespace = await client.workflow_service.describe_namespace(
        DescribeNamespaceRequest(namespace=client.namespace),
        timeout=timeout,
    )
    assert namespace.namespace_info.name == "default"
    assert namespace.namespace_info.id
    assert namespace.config.workflow_execution_retention_ttl.ToTimedelta() == timedelta(days=7)

    await client.workflow_service.list_workflow_executions(
        ListWorkflowExecutionsRequest(namespace=client.namespace, page_size=1),
        timeout=timeout,
    )


def test_temporal_web_ui():
    with httpx.Client(timeout=5, follow_redirects=True, trust_env=False) as client:
        response = client.get("http://127.0.0.1:8233/")
        namespace = client.get("http://127.0.0.1:8233/api/v1/namespaces/default")
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]
    assert namespace.status_code == 200
    assert namespace.json()["namespaceInfo"]["name"] == "default"
