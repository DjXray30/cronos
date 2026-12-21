# Cronos

**Pitch:** A dependency-aware, distributed work-coordination engine that guarantees at-least-once execution of interdependent tasks without centralized orchestration bottlenecks or double-execution faults.

---

## 1. Architecture-at-a-Glance

The Cronos System Architecture relies on a decentralized, stateless processing model coordinated strictly through a transactional relational Datastore (PostgreSQL). It intentionally omits message brokers or external distributed-lock managers in favor of PostgreSQL's robust concurrency controls (`SELECT ... FOR UPDATE SKIP LOCKED`) and `LISTEN`/`NOTIFY` IPC for reactive task acquisition, delivering an at-least-once task execution engine.

The architecture consists of a single, modular Go binary that boots specific roles via CLI flags (`cronos --role=api`, `cronos --role=worker`). One binary serves both the API Gateway for synchronous REST API Workflow submissions and independent, event-driven Worker Daemons that reactively acquire `Eligible` Tasks via `LISTEN`/`NOTIFY`, execute each Task's idempotent webhook bound to a heartbeat-derived `context.Context` with automatic cancellation, evaluate the DAG in each commit, and run the Active Reaper and BackoffScheduler in the background. The binary traps `SIGTERM`/`SIGINT` for graceful shutdown. Observability is provided by OpenTelemetry distributed tracing (Jaeger), mapping `workflow_id` to the OTel root Trace ID. The entire architecture is deployable as a single local Docker Compose unit (including Jaeger), eliminating multi-image build pipelines while preserving stateless execution. Components and topology are described in `05_system_architecture_design.md`; the diagram below is its §3 diagram.

### Component Diagram

```mermaid
flowchart TD
    Client([API Client])

    subgraph Compose["Docker Compose project cronos"]
        API["cronos-api\ncronos --role=api\nREST API, swaggo OpenAPI"]
        Worker["cronos-worker x3\ncronos --role=worker\nLISTEN/NOTIFY, claim, execute, commit,\nActive Reaper, BackoffScheduler"]
        DB[("postgres\nPostgreSQL Datastore")]
        Jaeger["jaeger\nDistributed Tracing"]
        Vol[("pgdata volume")]
    end

    Client -->|"POST /api/v1/workflows, GET /api/v1/workflows/{id}, GET /api/v1/health on 127.0.0.1:API_PORT"| API

    API -->|"SQL: insert Workflow and Tasks, NOTIFY task_eligible, status queries"| DB
    Worker <-->|"LISTEN task_eligible, SKIP LOCKED claim, heartbeat, commit"| DB
    API -.->|"OTLP traces, port 4317"| Jaeger
    Worker -.->|"OTLP traces, port 4317"| Jaeger
    DB --- Vol

    API ==>|"depends_on: service_healthy"| DB
    API ==>|"depends_on: service_started"| Jaeger
    Worker ==>|"depends_on: service_healthy"| DB
    Worker ==>|"depends_on: service_started"| Jaeger

    classDef go fill:#00ADD8,stroke:#000,stroke-width:2px,color:#fff;
    classDef db fill:#336791,stroke:#000,stroke-width:2px,color:#fff;
    classDef trace fill:#F5A623,stroke:#000,stroke-width:2px,color:#000;

    class API,Worker go;
    class DB,Vol db;
    class Jaeger trace;
```

---

## 2. Prerequisites

To build, test, and run the system locally, ensure you have the following installed:

- **Go:** Version `1.26` or later (the minimum in `01_architecture_and_stack_decision_record.md`, from the `go.mod` `go` directive), to build and test on the host.
- **Docker & Docker Compose:** For running the local single-node cluster. Deploy targets need Docker Compose 2.24.4 or later (§6).
- **Git:** For source control and CI/CD operations

Docker Compose runs these images (`docker-compose.yml`, `Dockerfile`):

| Service | Image |
| :--- | :--- |
| `postgres` | `postgres:18-trixie` (PostgreSQL 18) |
| `jaeger` | `jaegertracing/jaeger:2.23.0` (Jaeger 2) |
| `cronos-api`, `cronos-worker` | `cronos:local`, built from the `Dockerfile`: build stage `golang:1.26-alpine3.25` with `CGO_ENABLED=0` and `GOTOOLCHAIN=local`, runtime stage `alpine:3.25` |

---

## 3. Local Setup and Installation

Cronos relies on an environment configuration file to boot.

1. Copy the template to `.env` in the project root: `cp .env.example .env`. Docker Compose does not start without it.
2. Adjust values if needed. Every variable, its default and its startup check are listed in `09_environment_configuration_template.md`, which reproduces the template.

---

## 4. How to Run the System

Cronos is designed for operational simplicity with a single local Docker Compose deployment. To launch the Datastore, Jaeger, one API Gateway and three Worker Daemons (all booted from the single compiled Go binary using CLI role flags):

```bash
# Build the cronos:local image and launch the entire stack in detached mode
docker compose up -d
```

The `cronos-api` and `cronos-worker` services have `pull_policy: build`, so `up` builds `cronos:local` from the `Dockerfile` each time; `postgres` and `jaeger` are pulled when missing.

Once it is up, these host addresses are available, all bound to loopback (`127.0.0.1`) only:

- **API Gateway:** `http://localhost:8080` (the port is `API_PORT` from `.env`)
- **Jaeger UI:** `http://localhost:16686`
- **OTLP (gRPC) trace receiver:** `localhost:4317`
- **Datastore (PostgreSQL):** `localhost:5432`

The schema is applied automatically only when the Datastore volume is empty. To apply a later migration to an existing volume:

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U user -d cronos < migrations/<NNN>_<name>_up.sql
```

To stop or reset the stack:

```bash
docker compose stop     # stop the containers; they stay stopped until started again
docker compose down     # remove the containers; keeps the Datastore volume and its data
docker compose down -v  # also delete the Datastore volume
```

`docker compose down -v` is also the recovery when the first initialization failed: the restarted Datastore has no schema marker, stays `unhealthy`, and the Cronos services never start.

You can verify the Datastore is ready by checking `pg_isready -h localhost -p 5432 -U user`, or the API Gateway with `curl http://localhost:8080/api/v1/health`.

---

## 5. How to Run the Test Suite

The test strategy strictly targets correctness, distributed concurrency safety, and the deterministic nature of state transitions. Due to the solo-developer constraint, testing relies on Go's standard tooling against a PostgreSQL that `DATABASE_URL` names; the full test plan is `10_test_plan_and_test_cases.md`.

**Run Unit Tests:**
Validates pure functions, acyclic dependency verification (cycle-detection algorithm), and payload validation.

```bash
go test -v -short -race ./...
```

**Run Integration and Concurrency Tests:**
Requires a running PostgreSQL with the migrations applied, named by `DATABASE_URL` (for example the Compose `postgres` service, reached at `localhost:5432`); tests that need it are skipped when `DATABASE_URL` is unset. Validates atomic SQL transactions, cascading relational updates, the Active Reaper goroutine execution, PostgreSQL `LISTEN`/`NOTIFY` reactive task acquisition, and strict serialization utilizing the `FOR UPDATE SKIP LOCKED` primitive.

```bash
go test -v -tags=integration,concurrency -race ./...
```

---

## 6. How to Deploy

Build and deployment are automated by the GitHub Actions workflow `CI/CD`. Its authoritative definition is **11_ci_cd_pipeline_configuration.yaml**; `.github/workflows/ci.yml` is the installed copy, and the two must stay structurally identical.

### Pipeline

The pipeline runs on every pull request against `main` and on every push to `main`. It has eight jobs:

| Job | Runs after | Role |
| :--- | :--- | :--- |
| Lint & Static Analysis | — | gate: `golangci-lint` |
| Unit Tests | Lint | gate: `go test -short -race` |
| Integration & Concurrency Tests | Unit Tests | gate: applies `migrations/*_up.sql` to a PostgreSQL 18 service, runs the integration and concurrency suites, then the NFR-03 load step (1,000 submissions, all must return `201`) |
| Chaos Tests | Integration | gate: starts a Toxiproxy service and runs `go test -tags=chaos -race ./...`; no test file has the `chaos` build tag, so this runs the untagged tests and nothing drives Toxiproxy yet |
| Security & Dependency Scan | Chaos | gate: `govulncheck` and `gosec` |
| API Contract Check | — (parallel) | gate: regenerates `api/` with the generator version pinned in `11_ci_cd_pipeline_configuration.yaml` (`swag init -d cmd/cronos,internal/api -g main.go -o api --outputTypes json,yaml`) and fails on any difference from the committed `api/swagger.json` and `api/swagger.yaml`, on any generator warning, or on any other file in `api/` |
| Build Image | all six gates | builds the container image |
| Deploy | Build | push to `main` only |

Build runs only if all six gating jobs pass. On a pull request it builds the image without logging in to the registry, pushing a tag or writing the build cache ("built, not published" in the run summary). Deploy never runs for a pull request.

A failing gate blocks the deploy, and it blocks the merge when a branch-protection rule on `main` requires the gating checks: Lint & Static Analysis, Unit Tests, Integration & Concurrency Tests, Chaos Tests, Security & Dependency Scan, API Contract Check and Build Image. That rule is an Operator setting (repository Settings → Branches).

### Published image

On a push to `main` with all gates green, the image is pushed to the GitHub Container Registry as `ghcr.io/<owner>/<repo>`, lowercased (GHCR requires lowercase). For this repository that is `ghcr.io/djxray30/cronos-dev`. Each push writes two tags that point at the same digest:

- `latest`, which moves with every green push to `main`;
- the full 40-character commit SHA, which is never overwritten.

The registry build cache is the tag `buildcache` of the same image, written only on a push to `main`. The image runs `/usr/local/bin/cronos` as its entrypoint, as the non-root user `cronos` (UID and GID `10001`), and declares no exposed port; the `--role=api` or `--role=worker` argument selects the role, and Docker Compose publishes the ports. The run summary lists both tags and the digest. To roll back, deploy the SHA tag of the previous green commit: re-run the Deploy job of that commit's pipeline run, or run the pull and `up -d` commands below on the target with that tag as `CRONOS_IMAGE`.

### Deploy setup

Deployment is configured with three repository secrets (Settings → Secrets and variables → Actions → Secrets):

| Secret | Value |
| :--- | :--- |
| `DEPLOY_HOST` | host name or IP address of the target; SSH on port 22 |
| `DEPLOY_USER` | login user on the target |
| `DEPLOY_SSH_KEY` | private key (OpenSSH format) authorized for `DEPLOY_USER` |

All three or none. With none set, Deploy runs only its preflight step and writes the notice *"Deployment is not configured: set the repository secrets DEPLOY_HOST, DEPLOY_USER and DEPLOY_SSH_KEY to enable it."* to the run summary; the run stays green. With one or two set, Deploy fails at preflight and names the missing secrets. Secret values are never printed.

The deployment directory on the target comes from the repository variable `DEPLOY_DIR` (Settings → Secrets and variables → Actions → **Variables**), default `/opt/cronos`. It must be an absolute path of letters, digits, `.`, `_`, `-` and `/`, not `/` itself, without `.` or `..` segments. The directory must already contain the Operator's `.env`, created from `.env.example`; a deploy fails if it is missing.

Target prerequisites:

| Item | Requirement |
| :--- | :--- |
| OS | Linux with a POSIX `sh`, `tar`, `gzip` and `curl` |
| Container engine | Docker Engine with the Compose plugin 2.24.4 or later |
| SSH | `sshd` on port 22, reachable from GitHub-hosted runners; key-based login for `DEPLOY_USER` |
| Permissions | `DEPLOY_USER` can run `docker` without `sudo` (member of the `docker` group) and can write the deployment directory |
| Files | `<DEPLOY_DIR>/.env`, created by the Operator from `.env.example` |
| Ports | `API_PORT` (default 8080) free on `127.0.0.1`, and the loopback ports 5432, 4317 and 16686 used by the Compose stack |

The runner trusts the target's SSH host key on first use (`StrictHostKeyChecking accept-new`) within each run. Runners are ephemeral, so every run trusts the key it is first shown.

If the package is private and the target cannot pull it, grant this repository access to the package (package settings → Manage Actions access).

### What a deploy does

On a push to `main` with the secrets set, Deploy runs these steps on the target over SSH, one connection per step:

1. **Ship the bundle** into the deployment directory: `docker-compose.yml`, `deploy/compose.deploy.yml`, `deploy/postgres/apply-migrations.sh` and `migrations/` (replaced as a whole). Nothing else in the directory is touched; `.env` is never created or modified: this step only checks that it exists, and step 5 reads only `API_PORT` from it on the target.
2. **Log in** to `ghcr.io` with the run's `GITHUB_TOKEN`, passed on stdin.
3. **Pull and start** the image this run published, through the override file `deploy/compose.deploy.yml`, which replaces the services' local build with `CRONOS_IMAGE`:

   ```bash
   CRONOS_IMAGE=ghcr.io/djxray30/cronos-dev:<commit-sha> docker compose -f docker-compose.yml -f deploy/compose.deploy.yml pull
   CRONOS_IMAGE=ghcr.io/djxray30/cronos-dev:<commit-sha> docker compose -f docker-compose.yml -f deploy/compose.deploy.yml up -d
   ```

4. **Log out** of `ghcr.io`, whether or not the previous steps succeeded.
5. **Verify health** on the target: `GET http://127.0.0.1:<API_PORT>/api/v1/health`, with `API_PORT` read from the target's `.env` (default 8080), every 2 seconds for up to 120 seconds after `up -d` returns. On the first `200` it also checks that exactly 1 `cronos-api` and 3 `cronos-worker` containers are running the deployed image. If no `200` arrives in time, the job fails with the last probe result and the output of `docker compose … ps -a`.

Only one deploy runs at a time. A deploy that starts while another is running waits for it and is never cancelled; if several are waiting, only the newest one runs.

### Runtime configuration

The deployed services take their configuration only from `<DEPLOY_DIR>/.env` on the target, maintained by the Operator; the pipeline does not set or override any runtime variable.

### Schema Migrations and Rollback Strategy

The schema is versioned strictly via numbered SQL migration files named `NNN_<name>_up.sql` and `NNN_<name>_down.sql`, today `001_initial_schema_up.sql` and `001_initial_schema_down.sql` (`08_database_schema_definition.md` §1).

If a deployment fails during schema migration, the explicit manual rollback procedure is:

1. Identify the failing migration number `NNN`.
2. Revert the binary deployment to the previous stable Docker image tag.
3. Manually execute that migration's `NNN_<name>_down.sql` against the production Datastore to revert schema state.
4. Verify system health via `GET /api/v1/health`.

The Datastore's init hook applies `migrations/*_up.sql` only when the `pgdata` volume is empty, so a deploy that ships a new migration (`002` and later) to an existing target does not apply it; apply it with the manual procedure in section 4.

---

## 7. Configuration Reference

For a complete breakdown of all configuration variables, allowable types, default values, and environment-specific tunings (Dev, Test, Prod), refer to the **[09_environment_configuration_template.md](09_environment_configuration_template.md)** file.

---

## 8. Current Status and Milestone Roadmap

The milestones, their planned day ranges and their delivery status are kept in one place: the 60-Day Milestone Roadmap of `02_product_vision_brief.md`.

---

## 9. Portfolio Positioning

Cronos demonstrates advanced distributed systems engineering by solving the decentralized task coordination problem using lease-based concurrency control, optimistic locking, and reactive PostgreSQL `LISTEN`/`NOTIFY` task acquisition. It highlights competencies in designing fault-tolerant architectures, implementing idempotent state machines over transactional datastores, and concurrent task coordination through application-layer decentralization, explicitly championing leveraging robust RDBMS transactional guarantees to eliminate complex external lock managers (e.g., Redis/Zookeeper). It operates robust fault-recovery mechanisms including `SIGTERM`/`SIGINT` graceful shutdown and heartbeat-derived `context.Context` cancellation. OpenTelemetry distributed tracing (Jaeger) visually proves concurrent execution of branch tasks. The CI pipeline provisions Toxiproxy for deterministic network-fault (chaos) tests, though no test in the repository drives it yet.
