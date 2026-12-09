# FlowPilot local infrastructure

The Compose project runs PostgreSQL, Temporal Server, and Temporal Web UI on a project-scoped bridge network. The API and worker can run directly on Windows.

| Service | Image | Host endpoint |
| --- | --- | --- |
| PostgreSQL | `postgres:16.16-bookworm` | `127.0.0.1:5432` |
| Temporal Server | `temporalio/server:1.32.2` | `127.0.0.1:7233` (gRPC) |
| Temporal Web UI | `temporalio/ui:2.58.1` | [http://127.0.0.1:8233](http://127.0.0.1:8233) |
| Temporal schema and namespace setup | `temporalio/admin-tools:1.32.2` | Internal one-shot services |

PostgreSQL stores data in the `flowpilot_postgres-data` named volume. Its first-run SQL provisions three databases. The `flowpilot_app` role owns `flowpilot`. The `flowpilot_temporal` role owns `temporal` and `temporal_visibility`. Neither role has administrative role attributes or access to the other's databases. The bootstrap role is reserved for initialization. Temporal's schema job uses the matching admin-tools image to initialize and bring forward its schema versions. The namespace job waits for gRPC health, then ensures the `default` namespace exists with seven-day retention on creation. Repeated starts reuse the existing databases and namespace. [PostgreSQL image initialization](https://github.com/docker-library/docs/blob/master/postgres/README.md), [Temporal PostgreSQL setup](https://github.com/temporalio/samples-server/blob/main/compose/docker-compose-postgres.yml)

## Run locally

From the repository root in PowerShell, with Docker Desktop running in Linux container mode:

```powershell
$env:COMPOSE_DISABLE_ENV_FILE = '1'
docker compose -f infra/compose.yaml config --quiet
docker compose -f infra/compose.yaml pull
docker compose -f infra/compose.yaml up -d --wait --wait-timeout 240
docker compose -f infra/compose.yaml ps -a
.\.venv\Scripts\python.exe -m pytest -q infra/tests
```

PostgreSQL readiness checks an authenticated query to the application database. Temporal's container checks the gRPC listener. The namespace setup checks gRPC health and describes the namespace before the UI starts. The UI health check requests its HTTP page. Both setup containers should show `Exited (0)`. The host tests verify PostgreSQL role scope, Temporal's namespace and SQL visibility, and UI HTTP. Running Pytest without a path selects the offline backend tests.

The [namespace setup script](temporal/setup-namespace.sh) succeeds when a lookup confirms the namespace. If creation is needed, it confirms the namespace after creation. Failed commands stay inside the bounded retry loop, with an attempt diagnostic and a nonzero exit if confirmation never succeeds.

To stop the project and retain its data, run `docker compose -f infra/compose.yaml stop`. Use the same `up -d --wait --wait-timeout 240` command to resume. Keep the named volume when taking down or recreating containers.

## Troubleshooting and security

- For port conflicts, check listeners on 5432, 7233, and 8233 with `netstat -ano` before startup. Check Docker Desktop and the selected Linux engine if Compose cannot connect.
- If readiness fails, inspect `docker compose -f infra/compose.yaml ps -a` and `docker compose -f infra/compose.yaml logs postgres temporal-schema temporal temporal-namespace temporal-ui`. PostgreSQL runs the provisioning SQL only on an empty data directory. Inspect an existing volume and its database owners before repairing a failed initialization.
- The database passwords are public development defaults. Temporal gRPC and Web UI run without authentication or TLS. Use synthetic data on trusted machines. Published ports bind to IPv4 loopback. Docker documents a same-L2 exposure caveat on Engine releases before 28.0.0. [Docker port publishing](https://docs.docker.com/engine/network/port-publishing/)
