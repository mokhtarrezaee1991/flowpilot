"""Local command-line client for the Temporal foundation demonstration."""

import argparse
import asyncio
import json
import sys
from dataclasses import asdict
from datetime import timedelta
from uuid import uuid4

from temporalio.service import RPCError

from flowpilot.orchestration.demo import MAX_WAIT_SECONDS, DemoInput, DemoResult, DemoWorkflow
from flowpilot.orchestration.temporal import TemporalConnection
from flowpilot.settings import Settings, load_settings


def wait_seconds(value: str) -> int:
    try:
        return DemoInput(wait_seconds=int(value)).wait_seconds
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"enter a whole number from 1 to {MAX_WAIT_SECONDS}"
        ) from error


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest="command", required=True)
    start = commands.add_parser("start", help="start a new demonstration")
    start.add_argument("--wait-seconds", type=wait_seconds, default=30)
    start.add_argument("--fail-first-attempt", action="store_true")
    commands.add_parser("status", help="inspect execution status").add_argument("workflow_id")
    commands.add_parser("signal", help="release the workflow wait").add_argument("workflow_id")
    result = commands.add_parser("result", help="wait for the final outcome")
    result.add_argument("workflow_id")
    result.add_argument("--wait-seconds", type=wait_seconds, default=10)
    return root


async def execute(args: argparse.Namespace, settings: Settings) -> dict[str, object]:
    connection = TemporalConnection(settings)
    rpc_timeout = timedelta(seconds=settings.temporal_health_timeout)
    try:
        client = await connection.client()
        if args.command == "start":
            workflow_id = f"flowpilot-demo-{uuid4()}"
            await client.start_workflow(
                DemoWorkflow.run,
                DemoInput(
                    wait_seconds=args.wait_seconds, fail_first_attempt=args.fail_first_attempt
                ),
                id=workflow_id,
                task_queue=settings.temporal_task_queue,
                execution_timeout=timedelta(seconds=args.wait_seconds + 60),
                rpc_timeout=rpc_timeout,
            )
            return {"workflow_id": workflow_id}

        handle = client.get_workflow_handle(args.workflow_id, result_type=DemoResult)
        if args.command == "status":
            description = await handle.describe(rpc_timeout=rpc_timeout)
            status = description.status.name if description.status is not None else "UNKNOWN"
            return {"workflow_id": handle.id, "run_id": description.run_id, "status": status}
        if args.command == "signal":
            await handle.signal(DemoWorkflow.continue_demo, rpc_timeout=rpc_timeout)
            return {"workflow_id": handle.id, "signal": "accepted"}
        async with asyncio.timeout(args.wait_seconds):
            result = await handle.result(
                follow_runs=False, rpc_timeout=timedelta(seconds=args.wait_seconds)
            )
        return {"workflow_id": handle.id, **asdict(result)}
    finally:
        await connection.close()


def main() -> int:
    args = parser().parse_args()
    try:
        settings = load_settings()
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        return 2
    try:
        response = asyncio.run(execute(args, settings))
    except TimeoutError:
        print(
            "Temporal request timed out. Use status to inspect a known workflow ID.",
            file=sys.stderr,
        )
        return 1
    except RPCError as error:
        print(f"Temporal demonstration RPC failed ({error.status.name}).", file=sys.stderr)
        return 1
    except Exception as error:
        print(f"Temporal demonstration request failed ({type(error).__name__}).", file=sys.stderr)
        return 1
    print(json.dumps(response))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
