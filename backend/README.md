# FlowPilot backend

The API is a FastAPI application factory. It loads settings and registers routes at creation. Its lifespan owns the PostgreSQL engine and the Temporal client holder. Both connect on demand so the API can start and serve liveness during a dependency outage.

| Module | Responsibility |
| --- | --- |
| `flowpilot.settings` | Typed process-environment configuration with safe validation errors |
| `flowpilot.api` | Application factory, dependency injection, health routes, sanitized errors and structured JSON log events |
| `flowpilot.persistence.database` | SQLAlchemy engine, Psycopg driver, session factory and read-only probe |
| `flowpilot.orchestration.temporal` | Lazy Temporal SDK client and namespace verification |

## Configuration

Use the `FLOWPILOT_` variables below. The application reads process environment variables directly. The local database password is a public development default that matches [Compose](../infra/README.md).

| Variable suffix | Default or allowed values |
| --- | --- |
| `APP_NAME`, `APP_VERSION` | `FlowPilot` and the installed package version |
| `ENVIRONMENT` | `local`, also accepts `test`, `staging`, `production` |
| `LOG_LEVEL` | `INFO`, also accepts `DEBUG`, `WARNING`, `ERROR`, `CRITICAL` |
| `DB_HOST`, `DB_PORT` | `127.0.0.1`, `5432` |
| `DB_NAME`, `DB_USER` | Restricted to `flowpilot` and `flowpilot_app` |
| `DB_PASSWORD` | `local-app-only` |
| `DB_CONNECT_TIMEOUT` | 3 seconds, integer from 2 through 60. Also bounds pool checkout. |
| `DB_HEALTH_TIMEOUT` | 2 seconds, greater than 0 and at most 60 |
| `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_TASK_QUEUE` | `127.0.0.1:7233`, `default`, `flowpilot` |
| `TEMPORAL_CONNECT_TIMEOUT`, `TEMPORAL_HEALTH_TIMEOUT` | 3 and 2 seconds respectively, each greater than 0 and at most 60 |

## Connections and health

Database sessions use synchronous SQLAlchemy with Psycopg, which works with the existing lockfile. Use `get_db_session` from synchronous FastAPI handlers. Async callers offload the entire database unit of work to a thread and keep its session inside that unit. Use `with session.begin()` to define a transaction explicitly. Session teardown rolls back unfinished work and returns its connection to the pool. The pool uses pre-ping, five persistent slots and up to five overflow connections. Shutdown disposes the pool.

The PostgreSQL probe performs a read-only query on a worker thread. Concurrent readiness requests share one in-flight probe. The HTTP deadline bounds the request's wait. Pool checkout has its own queue timeout, and libpq's connection timeout applies to establishing a connection. Pre-ping and the statement that sets the transaction-local `statement_timeout` run before the probe's `SELECT 1` has that server-side limit. A server statement timeout cannot enforce delivery of the response over a stalled network.

Shutdown rejects new probes and drains the current one before disposing the pool. It logs a warning if the drain exceeds the database health timeout. Cancellation of a caller waiting for cleanup does not stop the probe thread. A synchronous transport stall can delay application cleanup and process exit. If a hard shutdown deadline becomes a requirement, evaluate a separately managed async probe with verified cancellation semantics or an isolated probe process with a supervised lifecycle. Keep these changes separate from the current local foundation.

Temporal connects lazily with a bounded connection attempt and reuses the process client. Readiness uses a read-only namespace RPC with a deadline. An initial connection failure can be retried on a later request. The holder releases the client at shutdown. The installed Temporal SDK exposes no client close method. The task queue is available in settings for future workflow work.

- `GET /health/live` returns HTTP 200 without probing either dependency.
- `GET /health/ready` checks both dependencies concurrently. HTTP 200 means both are up. HTTP 503 includes a status for each dependency. The response and application logs omit connection details and raw exceptions.
- `GET /docs` and `GET /openapi.json` expose the API contract.

## Run and test

From the repository root in PowerShell, with the existing `.venv`:

```powershell
.\.venv\Scripts\python.exe -I -B -m uvicorn flowpilot.api.main:create_app --factory --host 127.0.0.1 --port 8000 --no-access-log
```

Stop the API with Ctrl+C in its PowerShell window. Start and stop Compose separately using the [infrastructure instructions](../infra/README.md).

Use the [Windows CPython 3.11 x64 lockfile](../requirements-dev-win-py311.lock) for the hash-checked install and editable setup. This lock has been verified on Windows. Linux CI will need its own dependency verification.

The default Pytest run selects `backend/tests`, isolates `FLOWPILOT_*` environment variables, and uses in-process test doubles and the SDK Activity test environment. The live suites must be selected explicitly and require the local Compose services. Workflow tests use unique queues and IDs, print history evidence, and replay the recorded histories.

```powershell
.\.venv\Scripts\python.exe -I -B -m pytest -q -p no:cacheprovider -W error
.\.venv\Scripts\python.exe -I -B -m pytest -q -s -p no:cacheprovider -W error backend/integration infra/tests
.\.venv\Scripts\ruff.exe check backend infra/tests
.\.venv\Scripts\ruff.exe format --check backend infra/tests
.\.venv\Scripts\python.exe -m pip check
```

## Temporal Worker and demonstration

The Worker is a separate process. It validates the Temporal namespace and polls the configured `FLOWPILOT_TEMPORAL_TASK_QUEUE`. It registers only the foundation demonstration Workflow and its preparation Activity. Ctrl+C drains the Worker through the SDK shutdown context, with a ten-second grace period before in-flight Activities are asked to cancel.

On Windows, run the Worker in the foreground of an interactive PowerShell window. Press Ctrl+C in that window and wait for `temporal_worker_stopped`. A Windows console control event was verified to start graceful shutdown and exit with code 0. A terminal may forward Ctrl+C as input, and a child process can inherit a setting that ignores Ctrl+C. If the shutdown event does not appear, check how the Worker was launched and use a foreground console that delivers the interrupt. [Windows console signal handling](https://learn.microsoft.com/en-us/windows/console/ctrl-c-and-ctrl-break-signals)

Workflows make deterministic scheduling decisions. Activities are the boundary for external I/O. The demo Activity uses synthetic inputs and produces no external effects. It can fail on the first attempt based on the attempt metadata supplied by Temporal. Its per-attempt limit is five seconds, its total scheduling limit is 20 seconds, and it can run at most twice. Activities can be retried and are not guaranteed to execute exactly once.

After the Activity succeeds, a durable timer bounds the wait for the `continue_demo` signal. The Workflow returns `signaled` if it receives the signal in time or `timed_out` if the timer fires first. A timeout is a completed demonstration with an explicit business outcome. Temporal retains the execution history while a Worker is stopped. A replacement Worker on the same queue resumes from that history. The integration suite fetches completed histories and uses the SDK's `Replayer` to check determinism.

From the repository root, start the [local infrastructure](../infra/README.md), then start the Worker in its own PowerShell window:

```powershell
.\.venv\Scripts\python.exe -I -B -m flowpilot.orchestration.worker
```

In another PowerShell window, use the same namespace and task queue settings:

```powershell
$python = '.\.venv\Scripts\python.exe'
$demo = 'flowpilot.orchestration.demo_client'
$run = & $python -I -B -m $demo start --wait-seconds 60 | ConvertFrom-Json
$run.workflow_id
& $python -I -B -m $demo status $run.workflow_id
& $python -I -B -m $demo signal $run.workflow_id
& $python -I -B -m $demo result $run.workflow_id --wait-seconds 10
```

Add `--fail-first-attempt` to the start command to exercise the retry. For a timeout demonstration, start with `--wait-seconds 5` and omit the signal. To try Worker recovery, wait for **Timer Started** in the UI, stop the Worker with Ctrl+C, send the signal while it is stopped, and restart the same Worker command before the deadline. The client's result wait limits the CLI call and does not cancel the Workflow.

Open [Temporal Web UI](http://127.0.0.1:8233), select the configured namespace (`default` locally), and search for the full Workflow ID. In the execution history, check the Activity's attempt and last failure, **Timer Started**, **Workflow Execution Signaled**, **Timer Canceled** or **Timer Fired**, and **Workflow Execution Completed**.

## Failure and recovery

Liveness can remain HTTP 200 while PostgreSQL or Temporal is unavailable. Readiness reports each dependency and returns HTTP 503 when either fails its check. PostgreSQL also backs Temporal, so a PostgreSQL outage can eventually affect both. Readiness checks the namespace through the Temporal API. A stopped Worker can leave the API ready while Temporal queues work for a replacement Worker on the same task queue. A Worker restart does not extend an existing durable timer.

To repeat the local outage check, leave the API running. In another PowerShell window, set `$env:COMPOSE_DISABLE_ENV_FILE = '1'`, then use `docker compose -f infra/compose.yaml stop postgres` and `docker compose -f infra/compose.yaml start postgres`. Repeat with `temporal` in place of `postgres`, allowing readiness to return to 200 between outages. Check `http://127.0.0.1:8000/health/live` and `/health/ready` before, during, and after each outage.

This foundation is for local development. The [infrastructure instructions](../infra/README.md) describe Temporal's lack of authentication and TLS, the loopback port mappings, and Docker Engine's port-isolation caveat. The PostgreSQL transport and Windows signal-delivery limits above still apply.

Before starting Phase 5, use the verified Windows environment and confirm the offline suite, Compose health, live suite, and replay pass. Keep the application database separate from Temporal storage. The next implementation step is to define the application schema and migration boundary for incident intake, deduplication, and durable Workflow start requests.
