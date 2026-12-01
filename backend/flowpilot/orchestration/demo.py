"""Synthetic workflow used to verify Temporal execution primitives."""

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import Literal

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

MAX_WAIT_SECONDS = 300


@dataclass(frozen=True)
class DemoInput:
    wait_seconds: int = 30
    fail_first_attempt: bool = False

    def __post_init__(self) -> None:
        if type(self.wait_seconds) is not int or not 1 <= self.wait_seconds <= MAX_WAIT_SECONDS:
            raise ValueError(f"wait_seconds must be an integer from 1 through {MAX_WAIT_SECONDS}")
        if type(self.fail_first_attempt) is not bool:
            raise ValueError("fail_first_attempt must be a boolean")


@dataclass(frozen=True)
class DemoResult:
    outcome: Literal["signaled", "timed_out"]
    activity_attempt: int


@activity.defn(name="flowpilot.foundation.demo.prepare")
async def prepare_demo(fail_first_attempt: bool) -> int:
    """Return the Temporal attempt number and optionally fail attempt one."""
    attempt = activity.info().attempt
    if fail_first_attempt and attempt == 1:
        raise ApplicationError("Synthetic first-attempt failure", type="DemoTransientFailure")
    return attempt


@workflow.defn(name="flowpilot.foundation.demo")
class DemoWorkflow:
    def __init__(self) -> None:
        self._continued = False

    @workflow.run
    async def run(self, request: DemoInput) -> DemoResult:
        attempt = await workflow.execute_activity(
            prepare_demo,
            request.fail_first_attempt,
            start_to_close_timeout=timedelta(seconds=5),
            schedule_to_close_timeout=timedelta(seconds=20),
            retry_policy=RetryPolicy(
                initial_interval=timedelta(seconds=1),
                maximum_attempts=2,
            ),
        )
        try:
            await workflow.wait_condition(
                lambda: self._continued,
                timeout=timedelta(seconds=request.wait_seconds),
            )
        except asyncio.TimeoutError:
            return DemoResult(outcome="timed_out", activity_attempt=attempt)
        return DemoResult(outcome="signaled", activity_attempt=attempt)

    @workflow.signal
    def continue_demo(self) -> None:
        self._continued = True
