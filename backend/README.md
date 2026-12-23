# FlowPilot backend

The API is a FastAPI application factory. It loads settings and registers routes at creation. Its lifespan owns the PostgreSQL engine and the Temporal client holder. Both connect on demand so the API can start and serve liveness during a dependency outage.

| Module | Responsibility |
| --- | --- |
| `flowpilot.settings` | Typed process-environment configuration with safe validation errors |
| `flowpilot.api` | Application factory, dependency injection, health routes, sanitized errors and structured JSON log events |
| `flowpilot.persistence.database` | SQLAlchemy engine, Psycopg driver, session factory and read-only probe |
| `flowpilot.orchestration.temporal` | Lazy Temporal SDK client and namespace verification |
| `flowpilot.orchestration.incident_workflow` | Replay-safe incident start contract and Workflow shell |
| `flowpilot.orchestration.incident_temporal` | Bounded start, candidate lookup, and original-history verification |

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
| `INTAKE_BODY_TIMEOUT` | 5 seconds total for body receipt, greater than 0 and at most 60 |
| `INTAKE_LOCK_TIMEOUT_MS` | 1,000 ms per PostgreSQL lock wait, integer from 1 through 60,000 |
| `INTAKE_STATEMENT_TIMEOUT_MS` | 3,000 ms per PostgreSQL statement, integer from 1 through 60,000 |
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

The Worker is a separate process. It validates the Temporal namespace and polls the configured `FLOWPILOT_TEMPORAL_TASK_QUEUE`. It registers the demonstration Workflow and its preparation Activity, plus `FlowPilotIncidentWorkflowV1`. Ctrl+C drains the Worker through the SDK shutdown context, with a ten-second grace period before in-flight Activities are asked to cancel.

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

For Phase 5 development, use the verified Windows environment and confirm the offline suite, Compose health, live suite, and replay pass. Keep the application database separate from Temporal storage.

## Application persistence and migrations

The initial revision, `0001_intake_foundation`, uses the `flowpilot_app` role in the `flowpilot` database and targets `public`. Temporal's history and visibility databases remain separate. The API and Worker startup commands do not run migrations. The synchronous SQLAlchemy models share one metadata registry and are separate from API schemas. The caller owns transaction boundaries.

| Table | Responsibility and relationships |
| --- | --- |
| `monitoring_events` | Stores the accepted alert, occurrence and receipt timestamps, and a 64-character lowercase SHA-256 fingerprint. The unique `(run_id, source_id, event_id)` key arbitrates concurrent deliveries. Checks require nonblank identities and content and the supported application-unavailable kind. |
| `incidents` | Holds one incident per accepted event through a unique foreign key. Its unique Temporal Workflow ID is generated from the incident UUID. Its business status is `OPEN`, `FOLLOW_UP`, or `RECOVERED`, with a reason and positive revision. |
| `outbox_messages` | References the incident and allows one `START_INCIDENT_WORKFLOW` request per incident. States are `PENDING`, `DELIVERED`, and `FAILED`. Checks enforce a nonnegative attempt count, a delivery timestamp only for delivered rows, and an error code for failed rows. A partial index on `(available_at, id)` supports pending selection. |
| `business_audit_events` | Records accepted, conflicting, or rejected intake with object-shaped JSONB details. Accepted and conflicting records link to an incident. An invalid alert can be audited without an incident. A reason is required for conflict or rejection. An index on `(incident_id, recorded_at, id)` supports incident history. |

Primary keys are application-assigned UUIDs, generated on ORM insert when omitted. Foreign keys prohibit deleting referenced rows. Timestamps use PostgreSQL `timestamptz` and connections use UTC. Receipt, creation, and audit timestamps default to the database transaction timestamp. Updating incident timestamps and revisions is the future caller's responsibility.

Intake creates the event, incident, start request, and accepted audit row in one transaction. PostgreSQL's unique constraint resolves competing inserts. A separate read in the same READ COMMITTED transaction sees the winning row and its incident. A matching fingerprint returns the original correlation. A mismatch commits a conflict audit row and preserves the accepted event. The outbox holds a durable request, while Temporal owns execution state and history. Relay retry and reconciliation behavior and audit retention and immutability rules are deferred.

From the repository root in PowerShell, with PostgreSQL running, check the database target before applying migrations. Alembic reads the same typed settings as the backend and checks the connected database, role, and schema. Migration commands use a live connection. Run them one at a time.

```powershell
.\.venv\Scripts\python.exe -I -B -m alembic -c backend/alembic.ini current
.\.venv\Scripts\python.exe -I -B -m alembic -c backend/alembic.ini upgrade head
.\.venv\Scripts\python.exe -I -B -m alembic -c backend/alembic.ini check
```

The downgrade drops the four application tables. Exercise downgrade and re-upgrade with the isolated integration test, which creates and cleans up a randomly named schema using the application role. It leaves local `public` data untouched. The migration tests also check repeat upgrades, metadata drift, database constraints, concurrent deduplication, and transaction rollback.

```powershell
.\.venv\Scripts\python.exe -I -B -m pytest -q backend/integration/test_persistence_migrations.py
```

## Monitoring event intake

`POST /v1/monitoring-events` accepts a UTF-8 JSON object up to 8,192 bytes with these seven required fields:

- `runId`, `sourceId`, `eventId`, and `assetId` are case-sensitive identifiers of up to 128 ASCII characters. They start with an alphanumeric character and may also contain periods, underscores, and hyphens. The registered synthetic source is `monitor-sim`, and the simulated application server is `app-01`.
- `kind` is `APPLICATION_UNAVAILABLE`. `symptom` is nonblank Unicode text of up to 512 characters with no control characters or unpaired surrogates.
- `occurredAt` uses `YYYY-MM-DDTHH:MM:SS[.ffffff]` with `Z` or an explicit numeric offset. It allows up to six fractional digits and is normalized to UTC. The unknown offset `-00:00` is rejected. PostgreSQL supplies receipt time.

An example request is:

```json
{"runId":"manual-01","sourceId":"monitor-sim","eventId":"alert-01","assetId":"app-01","kind":"APPLICATION_UNAVAILABLE","occurredAt":"2026-12-09T12:00:00+02:00","symptom":"Service unavailable"}
```

Fingerprint version 1 hashes the UTF-8 encoding of the ASCII prefix `flowpilot.monitoring-event.v1` plus a newline and the normalized object serialized as compact JSON. Object keys are the seven wire field names sorted lexicographically, separators have no spaces, and Unicode is emitted directly. Normalize the symptom to NFC and preserve its whitespace and case. Render the occurrence timestamp in UTC with six fractional digits and uppercase `Z`. The seven values are strings. Nulls, missing fields, unknown fields, duplicate object keys, numeric timestamps, numeric coercion, and nonstandard JSON numeric constants are rejected. Receipt time, headers, and all other transport metadata are excluded. Freeze this version for repeated event comparisons. A new canonicalization version needs an explicit compatibility plan for stored fingerprints.

HTTP `201` returns the new identifiers, and HTTP `200` returns the same identifiers with `"outcome":"duplicate"` for an identical delivery. A successful response has this shape:

```json
{"outcome":"accepted","incidentId":"9fb10ea0-ae72-4814-862c-086280a9ce2b","workflowId":"flowpilot-incident-9fb10ea0-ae72-4814-862c-086280a9ce2b"}
```

HTTP `409` returns `{"error":{"code":"event_identity_conflict","message":"Event identity was already used with different content"}}`. HTTP `422` returns a sanitized error for invalid deliveries. Rejection creates only an audit record with a bounded reason and, where available, known contract field names. Identical replay adds no rows. Conflict records a reason linked to the existing incident. Raw malformed payloads and conflicting values are excluded from audit details. A successful response confirms persisted intake and a durable start request, and Workflow dispatch belongs to the future relay.

Five seconds gives a local sender time to deliver the small JSON body while bounding incomplete uploads. The deadline covers the entire stream and an oversized body still stops at the 8,192-byte limit. A timed-out body is audited and returns `408 body_timeout` when the connection can carry a response. A peer disconnect is audited as `client_disconnected`, with a sanitized `400` if a response can be delivered.

The one-second lock limit allows short concurrent insert waits. The three-second statement limit leaves room for local database work while bounding each statement. Intake sets both limits transaction-locally, including for rejection audits. PostgreSQL lock and statement cancellations roll back the transaction and return `503 intake_db_timeout`. Clients can retry with the same event identity. Pool checkout, connection setup, and transport stalls have separate behavior. These limits do not guarantee an end-to-end deadline or bounded process exit.

The current endpoint is a localhost simulation. Source registration validates the supplied source ID. It does not authenticate the caller. Use synthetic data only. Transport disconnects can prevent receipt of a complete delivery. Audited rejection requires the application database to be available.

```powershell
.\.venv\Scripts\python.exe -I -B -m pytest -q backend/tests/test_monitoring_intake.py
.\.venv\Scripts\python.exe -I -B -m pytest -q backend/integration/test_monitoring_intake_postgres.py
```

### Incident Workflow foundation

`FlowPilotIncidentWorkflowV1` accepts `IncidentWorkflowInputV1` with canonical UUID strings
for the incident and outbox message. The shell waits for the `complete_shell` signal and
returns the input. It has no Activities, business updates, or Continue-As-New. Its signal
exists for isolated foundation tests, and an unsignaled shell waits indefinitely.

`IncidentTemporalAdapter` uses a connected client in the expected namespace. Starts use
`flowpilot-incident-<incident_id>`, `REJECT_DUPLICATE` for closed executions, `FAIL` for
running conflicts, and a one-attempt Workflow retry policy. Start, describe, and history
reads have five-second RPC and caller deadlines. A transport failure or timeout after
submission can leave the outcome unknown.

The adapter exposes start, candidate lookup, and verification separately. It reads event
1 for the exact run in the configured namespace and checks the Workflow ID and type,
original and first run IDs, and both IDs decoded from the recorded start input. Memo aids
inspection. When a duplicate response supplies a canonical run ID, the adapter returns
it as a candidate. If the current and first run IDs are both supplied they must match.
Malformed or conflicting IDs yield an uncertain duplicate with no candidate. A response
without IDs still establishes that Temporal rejected a duplicate. Preserve that positive
observation even when no run can be pinned. Persist a usable candidate before further
remote verification. Pass it as `known_run_id` on a subsequent lookup.
Lookup failure preserves that candidate, and `NOT_FOUND` with a known candidate means
missing evidence. A different observed run cannot replace the known candidate.
A duplicate response or a positive lookup still requires history verification.
Missing or unreadable history, unavailability, and inconsistent run evidence cannot
confirm delivery. Even a describe `NOT_FOUND` requires the caller to establish retention,
deployment identity, and eligibility before considering another start.

With local Temporal running, use these PowerShell commands from the repository root.
The integration command starts its own Workers on isolated queues, creates fresh synthetic
IDs, and prints the run IDs and recorded event numbers for replay and Worker replacement.

```powershell
.\.venv\Scripts\python.exe -I -B -m pytest -q backend/tests/test_incident_temporal.py
.\.venv\Scripts\python.exe -I -B -m pytest -q -s backend/integration/test_incident_workflow.py
```

In the Temporal UI, open a printed Workflow ID in the local `default` namespace. Inspect the
start input, completion signal, and terminal event. The replacement test gracefully stops
the first Worker, sends a signal while no Worker is polling, and starts a second Worker
instance in the same pytest process. Both instances can have the same Worker identity.
Future integration scenarios include a graceful operating-system process restart with a
new process ID and abrupt crash recovery with the first process terminated before cleanup.

The Worker only registers the shell. Intake still records the start intent in PostgreSQL.
The future relay owns authorization, candidate persistence, fencing, and delivery audit.
These tests need no application migration and do not dispatch the existing pending incident.

### Outbox persistence migration

Quiesce application writers and drain their transactions before upgrading or downgrading
revision `0002_outbox_relay_persistence`. Keep any relay or manual writer idle until the
migration finishes. PostgreSQL takes exclusive locks on the audit table and then the outbox
table, matching intake's write order. The transaction-local lock timeout is two seconds per
lock acquisition. If it expires, the revision and schema changes roll back. Clear the
blocker before retrying. The locks also block readers while held.

Upgrade preserves pristine pending rows and refuses historically attempted or terminal
legacy rows. Downgrade refuses to discard relay metadata, terminal outcomes, or relay
audit records. Run one migration process at a time.
