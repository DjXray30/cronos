# Cronos

Cronos runs Workflows, directed acyclic graphs (DAGs) of Tasks, across several Workers. The Workers need no central scheduler, because PostgreSQL is their only coordination point.

It guarantees:

- Every Task runs at least once and can run more than once, for example after a Worker crashes mid-Task. Tasks must therefore be idempotent.
- Only one Worker holds a Task at a time, under a Lease the Datastore enforces and revalidates on every commit.
- A Task that fails its last attempt takes its dependents and its Workflow with it.

It deliberately leaves out:

- exactly-once processing
- conditional Task branching, or changing a Workflow based on outcomes
- authentication (AuthN) and authorization (AuthZ)
- multi-tenancy
- a web UI or dashboard (it is API only)
- auto-scaling Worker pools
- external message brokers (such as Kafka or RabbitMQ) or distributed lock services (such as Redis)

Contents:

- [Architecture Overview](#architecture-overview)
- [Quick Start](#quick-start)
- [Submit and Query a Workflow](#submit-and-query-a-workflow)
- [Configuration](#configuration)
- [Project Structure](#project-structure)
- [Tests](#tests)
- [Migrations](#migrations)
- [API Contract](#api-contract)
- [CI/CD](#cicd)
- [Observability](#observability)
- [Further Documentation](#further-documentation)
- [License](#license)

## Architecture Overview

One Go binary runs as the API Gateway, which takes submissions, or as a Worker, which runs Tasks.

```mermaid
flowchart LR
    subgraph workers["Workers (--role=worker)"]
        w1["Worker 1"]
        w2["Worker 2"]
        w3["Worker 3"]
    end
    client["Client"] -->|"HTTP /api/v1"| api["API Gateway<br/>(--role=api)"]
    api -->|"one transaction per submission"| db[("Datastore<br/>PostgreSQL 18")]
    db -->|"NOTIFY task_eligible"| workers
    workers <-->|"claim with SKIP LOCKED, heartbeat, commit"| db
    workers -.->|"webhook call"| target["Webhook target (outside the stack)"]
    api -->|"OTLP traces"| jaeger["Jaeger"]
    workers -->|"OTLP traces"| jaeger
```

- **Roles.** `cronos --role=api` runs the API Gateway and `cronos --role=worker` runs a Worker. Any other value, or none, exits with an error. All four Cronos containers run the same image.
- **Submission.** The API Gateway validates a Workflow and stores it with its Tasks in one transaction. Tasks without prerequisites become `Eligible`, and the rest wait as `Pending`.
- **Acquisition.** Workers wait on `LISTEN task_eligible` and wake on `NOTIFY`. A fallback sweep every `LISTEN_FALLBACK_SWEEP_SECONDS` catches a notification that went missing.
- **Leases.** A Worker claims a Task with `SELECT … FOR UPDATE SKIP LOCKED`, so two Workers never take the same one. It renews the Lease by heartbeat while the Task runs, and its commit succeeds only if the Lease is still its own. A Worker that loses its Lease stops the Task and does not commit.
- **Inside each Worker.** The Active Reaper returns to `Eligible` any Task whose Lease has lapsed. The BackoffScheduler wakes Workers when a retried Task's backoff is over. DAG evaluation makes a Task `Eligible` once its prerequisites have succeeded, and marks its dependents and Workflow `Failed` when it fails its last attempt.
- **Shutdown.** On `SIGTERM` or `SIGINT` a Worker stops claiming and gives its running Task up to `SHUTDOWN_TIMEOUT_SECONDS` to finish.

## Quick Start

The whole stack runs on one machine, in Docker. You need:

- Git
- Docker Engine 25.0 or later, with the Compose plugin 2.24.4 or later
- `curl` 7.71 or later, for `--retry-all-errors`
- `uuidgen` (on Linux without it, the examples read `/proc/sys/kernel/random/uuid` instead)
- Go 1.26 and a C compiler, only to build or test outside containers

The commands are for a POSIX shell (Linux, macOS). On Windows, use WSL or Git Bash.

Clone the repository and enter it, unless you already have a clone:

```bash
git clone https://github.com/DjXray30/cronos-dev.git
```

```bash
cd cronos-dev
```

Compose will not start without a `.env` file at the repository root. Create one from the example:

```bash
cp .env.example .env
```

Start the stack. The first run builds the `cronos:local` image, which is the slow part:

```bash
docker compose up -d
```

It returns once the Datastore is healthy and its schema applied, but the API Gateway may still be starting. This waits up to a minute for it and prints `{"status":"ok"}`:

```bash
curl -fsS --retry 30 --retry-delay 2 --retry-all-errors http://127.0.0.1:8080/api/v1/health
```

`GET /api/v1/health` answers `200` with `{"status":"ok"}` when the API Gateway can reach the Datastore, and `503` with `{"status":"unavailable"}` when it cannot.

List the containers to see each one's state. `postgres` and `cronos-api` should show `healthy` (`cronos-api` reads `health: starting` for its first few seconds), and the three Workers and Jaeger `Up`:

```bash
docker compose ps
```

Every port is bound to `127.0.0.1`, because the credentials are development defaults:

| Service | Address |
| :--- | :--- |
| API Gateway | `http://127.0.0.1:8080` |
| Jaeger UI | `http://127.0.0.1:16686` |
| OTLP gRPC (traces) | `127.0.0.1:4317` |
| PostgreSQL | `127.0.0.1:5432`, user `user`, password `password`, database `cronos` |

If 8080 is taken, change `API_PORT` in `.env`, not with `export`. Compose would publish the exported port, but the API Gateway reads its port from `.env`, so requests would reach a port nothing listens on. The examples below assume 8080. The other three ports are fixed in `docker-compose.yml`. If one is taken, for instance 5432 by a local PostgreSQL, `docker compose up -d` stops with `address already in use`.

Stop the stack, keeping containers and data:

```bash
docker compose stop
```

Remove the containers, keeping the Datastore volume `pgdata` and the Workflows in it:

```bash
docker compose down
```

If the Datastore's first initialization fails, `postgres` stays `unhealthy` even after a restart, because the schema is applied only to an empty volume and this one is no longer empty. About two minutes later `docker compose up -d` exits with `dependency failed to start`, naming the `postgres` container, and the Cronos services never start. Removing the volume lets the next `docker compose up -d` start clean.

**This deletes the Datastore volume and every Workflow in it**, along with the containers:

```bash
docker compose down -v
```

## Submit and Query a Workflow

A two-Task Workflow is enough to see the whole cycle, from submission to final status. The examples pass values to each other through shell variables, so run them in one terminal session.

Every submission carries an `Idempotency-Key`, a UUID. Generate one:

```bash
KEY=$(uuidgen 2>/dev/null || cat /proc/sys/kernel/random/uuid)
```

In this request, `load` waits for `extract`, and neither has a payload, so both are no-ops that need no network.

```bash
BODY='{
  "tasks": [
    { "id": "extract" },
    { "id": "load", "prerequisites": ["extract"] }
  ]
}'
```

Submit it and keep the new Workflow's ID:

```bash
WORKFLOW_ID=$(curl -sS -D - -o /dev/stderr -X POST http://127.0.0.1:8080/api/v1/workflows \
  -H "Idempotency-Key: $KEY" -H "Content-Type: application/json" -d "$BODY" \
  | tr -d '\r' | sed -n 's|^[Ll]ocation: /api/v1/workflows/||p')
```

The response body is printed to your terminal, while the ID is read from the `Location` header. `tr -d '\r'` strips the carriage return that ends every HTTP header line, which would otherwise travel inside the ID. Check it:

```bash
echo "$WORKFLOW_ID"
```

If it prints an empty line, the API did not create a Workflow, and the body printed above says why. A `201` body looks like this, formatted for reading (the API returns one line):

```json
{
  "id": "d6fe85de-986d-43b8-b48b-78a3afd2e4cf",
  "idempotency_key": "dd6cecd6-7df5-4de4-93eb-e90635409e7e",
  "status": "Pending",
  "created_at": "2026-12-19T07:31:22.736913Z",
  "updated_at": "2026-12-19T07:31:22.736913Z",
  "tasks": [
    {
      "id": "3d9121e2-c2cc-4474-812a-8b07c27360b2",
      "name": "extract",
      "state": "Eligible",
      "attempt_count": 0,
      "created_at": "2026-12-19T07:31:22.736913Z",
      "updated_at": "2026-12-19T07:31:22.736913Z"
    },
    {
      "id": "df604e02-4ca4-44cb-abdf-3d66fdb1c94a",
      "name": "load",
      "state": "Pending",
      "attempt_count": 0,
      "created_at": "2026-12-19T07:31:22.736913Z",
      "updated_at": "2026-12-19T07:31:22.736913Z"
    }
  ]
}
```

The rules a first request tends to trip on:

- A Task's `id` is your name for it: any non-empty string, unique within the submission. It comes back as `name`, beside an `id` that Cronos generates.
- An omitted `payload` is stored as `{}`, a no-op that the Worker commits `Succeeded` without calling anything.
- `Idempotency-Key` is required and must be a UUID in hyphenated form, in upper or lower case.
- A Workflow holds at most 10,000 Tasks and a depth of 50. Each payload is at most 256 KiB, and a body over 256 MiB is refused with `413`.

Sending the same key again returns the stored Workflow with `200` rather than creating a second one. This prints the body, then the status code:

```bash
curl -sS -w '\n%{http_code}\n' -X POST http://127.0.0.1:8080/api/v1/workflows \
  -H "Idempotency-Key: $KEY" -H "Content-Type: application/json" -d "$BODY"
```

Query the Workflow by its ID. The path takes the Workflow ID, not the `Idempotency-Key`: the key there returns `404`, as if the Workflow did not exist.

```bash
curl -sS "http://127.0.0.1:8080/api/v1/workflows/$WORKFLOW_ID"
```

Within a second or two the Workflow has `Succeeded` (formatted for reading):

```json
{
  "id": "d6fe85de-986d-43b8-b48b-78a3afd2e4cf",
  "idempotency_key": "dd6cecd6-7df5-4de4-93eb-e90635409e7e",
  "status": "Succeeded",
  "created_at": "2026-12-19T07:31:22.736913Z",
  "updated_at": "2026-12-19T07:31:22.750913Z",
  "tasks": [
    {
      "id": "3d9121e2-c2cc-4474-812a-8b07c27360b2",
      "name": "extract",
      "state": "Succeeded",
      "attempt_count": 1,
      "created_at": "2026-12-19T07:31:22.736913Z",
      "updated_at": "2026-12-19T07:31:22.736913Z",
      "result_payload": {}
    },
    {
      "id": "df604e02-4ca4-44cb-abdf-3d66fdb1c94a",
      "name": "load",
      "state": "Succeeded",
      "attempt_count": 1,
      "created_at": "2026-12-19T07:31:22.736913Z",
      "updated_at": "2026-12-19T07:31:22.736913Z",
      "result_payload": {}
    }
  ]
}
```

- Workflow Status is `Pending`, `Succeeded` or `Failed`. There is no `Running`: a Workflow stays `Pending` while its Tasks run.
- Task State is `Pending`, `Eligible`, `Claimed`, `Succeeded` or `Failed`, and each Task reports its `attempt_count`.
- `result_payload` appears only on a `Succeeded` Task with a stored result. A no-op Task stores `{}`, and a webhook Task stores `status_code`, `body` (as text) and `body_truncated`.
- A failed attempt is retried after 2^attempt minutes. With the default `MAX_TASK_ATTEMPTS=3`, a failing Task takes about 6 minutes (2 + 4) to reach `Failed`, and its dependents and Workflow fail with it.

The response codes:

| Request | Code | Meaning |
| :--- | :--- | :--- |
| `POST /api/v1/workflows` | `201` | Created. `Location` holds the new Workflow's path |
| | `200` | The key was seen before, and this is the stored Workflow |
| | `400` | Malformed request, or a graph that was rejected (a cycle, an unknown prerequisite, a limit exceeded) |
| | `413` | Body over 256 MiB |
| | `500` | Outcome unknown. Retry with the same key |
| `GET /api/v1/workflows/{id}` | `200` | The Workflow |
| | `400` | `{id}` is not a UUID |
| | `404` | No Workflow has that ID |
| | `500` | The Datastore failed. Retry the request |

Errors share one envelope, like this `404`:

```json
{
  "error_code": "not-found",
  "message": "workflow not found",
  "details": {}
}
```

The full schema is in [`api/swagger.yaml`](api/swagger.yaml).

### Webhook Tasks

Any payload other than `{}` describes an HTTP call for the Worker to make. For example, with placeholder values:

```json
{
  "url": "https://example.com/hooks/cronos",
  "method": "POST",
  "headers": { "Authorization": "Bearer example-token" },
  "body": { "report": "daily" }
}
```

- `url` is required: an absolute `http` or `https` URL with a host and an optional port.
- `method` is `GET`, `POST`, `PUT`, `PATCH` or `DELETE`, and defaults to `POST`.
- `headers` holds string values. `Host`, `Content-Length`, `Transfer-Encoding` and `Connection` are refused.
- `body` is any JSON value, sent with `Content-Type: application/json` unless `headers` sets one.
- No other fields are allowed. A payload that breaks these rules, an explicit `null` included, fails its attempt. Like any failed attempt, it is retried after the backoff until `MAX_TASK_ATTEMPTS` runs out, even though it cannot succeed.
- A `2xx` answer succeeds. A `5xx` answer or a network error is retried, up to 4 tries within one attempt. Any other status fails the attempt.

The call is made from inside a Worker container, where `localhost` is the container itself. To reach a receiver on your own machine, have it listen on `0.0.0.0` and point `url` at the host. On Docker Desktop (macOS, Windows) the host is `host.docker.internal`. On Linux, use the gateway of the Compose network, which `docker network inspect cronos_default` lists under `Gateway`.

Every request carries an `Idempotency-Key` header of the form `<task id>_<attempt_count>`, using the Task `id` Cronos generated, the same for every try within one attempt. Delivery is at-least-once, so a receiver may see a request more than once, and the key lets it recognize the repeat.

## Configuration

Cronos reads its configuration from the environment at startup. Under Compose, that is your `.env`.

| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `DATABASE_URL` | string | none (required) | PostgreSQL connection string for both roles. `.env.example` has `postgres://user:password@localhost:5432/cronos?sslmode=disable`, for host runs. |
| `DB_MAX_OPEN_CONNS` | integer | `50` | Main connection pool limit, per process. |
| `API_HOST` | string | `0.0.0.0` | Address the API Gateway binds to. `127.0.0.1` keeps a host run off the network. |
| `API_PORT` | integer | `8080` | Port the API Gateway listens on. Compose also publishes it on `127.0.0.1` and uses it for the health check. |
| `LISTEN_FALLBACK_SWEEP_SECONDS` | integer | `30` | How often a Worker tries a claim regardless of notifications, which bounds the delay a missed `NOTIFY` can cause. |
| `LEASE_TTL_SECONDS` | integer | `30` | How long a Lease lasts without a heartbeat, by the Datastore's clock. A crashed Worker's Task waits up to this plus `REAPER_INTERVAL_SECONDS`. |
| `REAPER_INTERVAL_SECONDS` | integer | `1` | How often the Active Reaper returns Tasks with lapsed Leases to `Eligible`. |
| `HEARTBEAT_INTERVAL_SECONDS` | integer | `10` | How often a Worker renews its Lease while a Task runs. |
| `MAX_TASK_ATTEMPTS` | integer | `3` | Total runs per Task, the first included. `1` disables retries. |
| `SHUTDOWN_TIMEOUT_SECONDS` | integer | `15` | How long a stopping Worker gives its running Task before cancelling it. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | string | `http://localhost:4317` | OTLP gRPC endpoint for traces, as `http(s)://host[:port]`. |
| `OTEL_SERVICE_NAME` | string | `cronos` | `service.name` on every span. Jaeger lists the traces under it. |
| `LOG_LEVEL` | string | `info` | `debug`, `info`, `warn` or `error`. |
| `LOG_FORMAT` | string | `json` | `json` or `text`. |

`DATABASE_URL` is the only required variable. For the others, unset and empty both mean the default, except `OTEL_EXPORTER_OTLP_ENDPOINT`, where unset means `http://localhost:4317` and set but empty turns trace export off (spans are still created).

Startup fails, naming the variable, when:

- `DATABASE_URL` is unset or empty
- any other integer is not a positive whole number, or `API_PORT` is outside 1–65535
- `HEARTBEAT_INTERVAL_SECONDS` is not strictly below half of `LEASE_TTL_SECONDS`
- `LOG_LEVEL` or `LOG_FORMAT` holds a value other than those listed
- `OTEL_EXPORTER_OTLP_ENDPOINT` is not an `http` or `https` URL with a host and an optional port, without a path, query, fragment or user information

`DB_MAX_OPEN_CONNS` is per process, not a cluster limit. Each process also keeps a fixed 5-connection pool for heartbeats and commits, and each Worker one more connection for `LISTEN`. Peak use is (`DB_MAX_OPEN_CONNS` + 5) × processes + Workers: (50 + 5) × 4 + 3 = 223 for the Compose stack, above PostgreSQL's default `max_connections` of 100. Pools open connections on demand, so only heavy load comes near it. If yours might, lower `DB_MAX_OPEN_CONNS` in `.env` (15 gives (15 + 5) × 4 + 3 = 83) or raise `max_connections` in PostgreSQL.

`.env.example` holds values for running `cronos` directly on the host. Compose replaces `DATABASE_URL`, `OTEL_EXPORTER_OTLP_ENDPOINT` and `API_HOST` with in-network values, so the `localhost` in `.env` is not what the containers use. Everything else passes through.

Keep `SHUTDOWN_TIMEOUT_SECONDS` below the 30-second `stop_grace_period` in `docker-compose.yml`, or Docker kills a draining Worker before it finishes. Raise both together.

A change to `.env` takes effect with `docker compose up -d`.

## Project Structure

Each tracked part of the repository, and what it is for:

```text
.github/workflows/    CI/CD pipeline (ci.yml)
api/                  Generated API contract: swagger.json and swagger.yaml
cmd/cronos/           The binary's entry point and its two roles
deploy/
  postgres/           Datastore bootstrap script that applies migrations to a fresh volume
  compose.deploy.yml  Compose override the Deploy job uses on the target
docs/                 Design documents: scope, requirements, architecture, test plan
internal/
  api/                API Gateway: handlers, middleware, request and response types
  config/             Loading and validating the environment configuration
  db/                 Datastore connection pools and transactions
  logging/            Structured logger with trace correlation
  task/               Task States and the Task store
  tracing/            OpenTelemetry setup and the Workflow-to-trace rule
    tracingtest/      Fake OTLP collector, for tests only
  uuid/               UUID generation
  worker/             Worker Daemon: claim, execute, heartbeat, commit, and the background routines
  workflow/           Workflow validation, submission and storage
migrations/           SQL migrations, as _up.sql and _down.sql pairs
Dockerfile            Builds the cronos image
docker-compose.yml    Local stack: PostgreSQL, Jaeger, one API Gateway, three Workers
.env.example          Template for .env
.golangci.yml         Linter configuration
go.mod, go.sum        Go module and dependency checksums
README.md             This file
.dockerignore, .gitattributes, .gitignore
                      Build and Git housekeeping
```

The rest is development-process tooling and its records. None of it is needed to build, run or test Cronos.

```text
.acm/                 Records of the spec-review loop
.claude/              Agent skills that run Spec Kit
.specify/             Spec Kit templates and the engineering constitution
acm/                  Python CLI that drives the spec-review loop
specs/                One specification directory per slice
main.py, pyproject.toml
                      Entry point and packaging for acm
```

## Tests

Each command below is the one CI runs. Run them from the repository root. Every one uses `-race`, which needs cgo and a C compiler (`gcc` or `clang`). Without one, the run fails before any test compiles.

Unit tests:

```bash
go test -v -short -race ./...
```

The integration and concurrency tests need the stack up and a PostgreSQL reachable through `DATABASE_URL`, which the command below sets for that one run, pointing at the Compose Datastore. With `DATABASE_URL` unset, they skip and `go test` still reports `ok`, so a run can test nothing and look green.

```bash
DATABASE_URL='postgres://user:password@127.0.0.1:5432/cronos?sslmode=disable' go test -v -tags=integration,concurrency -race ./...
```

The suites create their own temporary databases and schemas. That leaves your Workflows in `cronos` alone, and it is why the role needs `CREATEDB`, which the Compose `user` has.

Chaos tests:

```bash
go test -v -tags=chaos -race ./...
```

No test carries the `chaos` tag yet, so this command runs only the untagged tests and exercises nothing chaos-specific. CI runs it with Toxiproxy in front of PostgreSQL, as the Chaos Tests job in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) shows.

## Migrations

On an empty `pgdata` volume, the Datastore applies the schema itself, running every forward migration (`migrations/*_up.sql`) during its first start and reporting healthy only after they all succeed. It never reapplies them to an existing volume.

The commands below run the `psql` inside the `postgres` container, where `./migrations/` is mounted read-only at `/cronos/migrations/`. No `psql` is needed on your machine.

The only migration so far is `001`. Rolling it back and applying it again is how you check that a migration pair works.

Stop the Cronos services first, so Workers neither sweep against missing tables nor hold a transaction that blocks `DROP TABLE`:

```bash
docker compose stop cronos-api cronos-worker
```

**Rolling back deletes every Workflow**: the down migration drops `task_edges`, `tasks` and `workflows`.

```bash
docker compose exec postgres psql -v ON_ERROR_STOP=1 -U user -d cronos -f /cronos/migrations/001_initial_schema_down.sql
```

Apply it again. The `NOTICE` that `uuid-ossp` already exists is expected, because the rollback leaves that extension in place:

```bash
docker compose exec postgres psql -v ON_ERROR_STOP=1 -U user -d cronos -f /cronos/migrations/001_initial_schema_up.sql
```

Start the services again:

```bash
docker compose start cronos-api cronos-worker
```

A later migration `NNN` comes as its own `_up.sql` and `_down.sql` pair. Apply it by hand with the same `psql` command as the reapply above, naming its own file. Apply pairs in ascending order and roll them back in descending order. Production rollback is covered in [Schema Migrations and Rollback Strategy](docs/12_project_readme_and_installation_guide.md#schema-migrations-and-rollback-strategy).

## API Contract

`api/swagger.json` and `api/swagger.yaml` are generated from the handler annotations and committed. Never edit them by hand. After changing an annotation, regenerate both:

```bash
go run github.com/swaggo/swag/cmd/swag@v1.16.6 init -d cmd/cronos,internal/api -g main.go -o api --outputTypes json,yaml
```

A handler outside `internal/api` must be added to `-d`. CI's API Contract Check regenerates the files and fails on any drift. Commit both files with the change.

## CI/CD

Nothing is published or deployed until every check has passed. The pipeline, [`.github/workflows/ci.yml`](.github/workflows/ci.yml), runs on pull requests to `main` and on pushes to `main`.

The checks run in order: Lint & Static Analysis → Unit Tests → Integration & Concurrency Tests → Chaos Tests → Security & Dependency Scan, with API Contract Check alongside. Build Image waits for all six, and Deploy follows it.

- On a pull request, Build Image builds the image without pushing it, and Deploy does not run.
- On a push to `main`, Build Image publishes `ghcr.io/djxray30/cronos-dev`, tagged `latest` and with the full commit SHA, and then Deploy runs.
- Deploy needs three repository secrets, `DEPLOY_HOST`, `DEPLOY_USER` and `DEPLOY_SSH_KEY`. With none set, it records a notice and the run stays green. With one or two, it fails at preflight and names the missing ones.

Preparing a target and the deploy itself are described in [How to Deploy](docs/12_project_readme_and_installation_guide.md#6-how-to-deploy).

## Observability

Traces go to Jaeger. Open its UI at `http://127.0.0.1:16686` and pick the service `cronos`, or whatever `OTEL_SERVICE_NAME` says.

A Workflow's trace ID is its workflow ID without hyphens. For the Workflow in your shell, this prints the trace's address:

```bash
echo "http://127.0.0.1:16686/trace/$(printf '%s' "$WORKFLOW_ID" | tr -d -)"
```

Logs are JSON, one object per line, and a line written inside a trace carries top-level `trace_id` and `span_id`. Compose prefixes each line with the container's name. Add `--no-log-prefix` for bare JSON. Read the Workers' logs, or `cronos-api`'s by naming it instead:

```bash
docker compose logs cronos-worker
```

To see a line per Task, set `LOG_LEVEL=debug` in `.env` and recreate the containers:

```bash
docker compose up -d
```

At the default `LOG_LEVEL=info`, `cronos-worker` writes no line with a succeeded Workflow's trace ID. Only a failing attempt's warning carries one. A `worker task commit` line, captured at `debug` and formatted for reading:

```json
{
  "time": "2026-12-19T07:31:56.907895528Z",
  "level": "DEBUG",
  "msg": "worker task commit",
  "trace_id": "5f87d42c3ba94d70969219000864708f",
  "span_id": "cd3b6d8dadfa16b6",
  "task_id": "c3b0331f-d0ce-4de5-a0fd-9173ea14926a",
  "workflow_id": "5f87d42c-3ba9-4d70-9692-19000864708f",
  "attempt_count": 1,
  "outcome": "committed",
  "state": "Succeeded"
}
```

`cronos-api`'s `request started` and `request completed` lines carry a `trace_id` too, but it is the HTTP request's trace, which Jaeger links to the Workflow's without sharing its ID.

## Further Documentation

For more detail, see the documents in `docs/`:

- [docs/docs_index.md](docs/docs_index.md): a map of every project document.
- [docs/02_product_vision_brief.md](docs/02_product_vision_brief.md): why Cronos exists, and what it leaves out.
- [docs/05_system_architecture_design.md](docs/05_system_architecture_design.md): the design in depth.
- [docs/09_environment_configuration_template.md](docs/09_environment_configuration_template.md): configuration for each environment.
- [docs/10_test_plan_and_test_cases.md](docs/10_test_plan_and_test_cases.md): the test plan and its test cases.
- [docs/12_project_readme_and_installation_guide.md](docs/12_project_readme_and_installation_guide.md): deployment, production rollback and the roadmap.

## License

No license has been chosen yet. Until one is, the code is shared for reading only, and no rights to use, copy or modify it are granted.
