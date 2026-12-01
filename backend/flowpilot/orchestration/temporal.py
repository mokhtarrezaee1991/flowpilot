"""Lazily connect to Temporal and verify the configured namespace."""

import asyncio
from datetime import timedelta

from temporalio.api.workflowservice.v1 import DescribeNamespaceRequest
from temporalio.client import Client

from flowpilot.settings import Settings


class TemporalConnection:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._client: Client | None = None
        self._connect_lock = asyncio.Lock()
        self._closed = False

    async def client(self) -> Client:
        async with asyncio.timeout(self.settings.temporal_connect_timeout):
            async with self._connect_lock:
                if self._closed:
                    raise RuntimeError("Temporal connection is closed")
                if self._client is None:
                    self._client = await Client.connect(
                        self.settings.temporal_address,
                        namespace=self.settings.temporal_namespace,
                        connect_timeout=timedelta(seconds=self.settings.temporal_connect_timeout),
                    )
                return self._client

    async def check(self) -> None:
        client = await self.client()
        await client.workflow_service.describe_namespace(
            DescribeNamespaceRequest(namespace=self.settings.temporal_namespace),
            timeout=timedelta(seconds=self.settings.temporal_health_timeout),
        )

    async def close(self) -> None:
        # The installed SDK Client has no public close method.
        async with self._connect_lock:
            self._closed = True
            self._client = None
