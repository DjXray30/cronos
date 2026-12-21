## (a) Concurrency Control & Lease Mechanism

**Decision:** Row-locking in the transactional Datastore with a Lease-expiry column.

**Alternatives Considered:**

1. Row-locking in the transactional Datastore with a Lease-expiry column (PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED`).
2. External distributed-lock service (e.g., Redis with Redlock or etcd).
3. Message-broker visibility timeout (e.g., AWS SQS or RabbitMQ).

**Rationale:** The scope mandates stateless Worker Daemons and delegates all serialization to the Datastore's transactional guarantees. By utilizing row-level locks (`SKIP LOCKED`) and an `expires_at` timestamp column, we achieve atomic claims and time-bounded Leases without introducing the operational overhead of a separate lock service or message broker. Commit-time revalidation is enforced natively via an optimistic `UPDATE ... WHERE id = X AND lease_token = Y AND worker_id = Z AND expires_at > NOW()`. Task acquisition is event-driven: PostgreSQL `LISTEN`/`NOTIFY` wakes sleeping Workers when a Task becomes `Eligible`, so Workers do not poll; a fail-safe sweep every `LISTEN_FALLBACK_SWEEP_SECONDS` catches missed notifications. This fulfills the requirement for distributed coordination without a central decision-maker while adhering to the 60-day solo execution constraint.

**Consequences:** Eliminates the need for Redis or Kafka. The Datastore becomes the absolute bottleneck for throughput, which is acceptable for the MVP scale. Requires careful SQL transaction and index design to prevent lock contention and deadlocks. `LISTEN`/`NOTIFY` demonstrates advanced PostgreSQL IPC and reduces idle CPU/IO overhead.

## (b) Primary Language/Runtime & API Framework

**Decision:** Go (Golang) with the standard `net/http` library.

**Alternatives Considered:**

1. Go with `net/http`.
2. Rust with Axum/Tokio.
3. Python with FastAPI.

**Rationale:** Go is the 2026 industry standard for highly concurrent distributed systems. Its native goroutines and channels make implementing the event-driven Worker Daemons straightforward. To eliminate multi-image build pipelines and orchestration complexity, the API Gateway and Worker components are a single modular Go binary that boots one role per process via a CLI flag (`cronos --role=api`, `cronos --role=worker`). The binary traps `SIGTERM`/`SIGINT` signals for graceful shutdown, draining in-flight Task executions before exit. All Task payload executions are bound to a heartbeat-derived `context.Context` with automatic cancellation on heartbeat failure. This vastly simplifies containerization and deployment while preserving stateless execution. It signals strong cloud-native backend competency. Rust introduces excessive compile-time overhead counterproductive to a 60-day solo deadline, while Python lacks the raw concurrency performance and seamless binary deployment.

**Consequences:** Eliminates the need for multiple Docker images. Requires strict management of goroutine lifecycles and context cancellation for Worker Daemons within the unified codebase. Results in extremely fast build times and minimal container footprints.

## (c) Datastore

**Decision:** PostgreSQL.

**Alternatives Considered:**

1. PostgreSQL (Relational).
2. MongoDB (Document).
3. Cassandra (Wide-column).

**Rationale:** PostgreSQL provides robust ACID compliance, explicit row-level locking (`FOR UPDATE SKIP LOCKED`), and mature `JSONB` support for arbitrary task payloads. It natively supports the required concurrency mechanisms, idempotency constraints, and graph relational integrity (for dependencies) mandated by the project constraints. Cassandra's eventual consistency is incompatible with strict lock enforcement, and MongoDB's relational guarantees are weaker for dependency graph verification.

**Consequences:** Enforces a rigid schema for core entity state while allowing flexibility for payloads. Requires structured migration management.

## (d) External API Paradigm & Contract Format

**Decision:** RESTful HTTP with `swaggo`-generated OpenAPI specification.

**Alternatives Considered:**

1. RESTful HTTP with hand-maintained OpenAPI 3.1 YAML.
2. RESTful HTTP with `swaggo` code-annotated OpenAPI generation.
3. gRPC with Protocol Buffers.
4. GraphQL.

**Rationale:** The Scope Ledger explicitly defines a synchronous REST API for Workflow submission. Maintaining a hand-written OpenAPI YAML file consumes engineering time with minimal architectural ROI for a backend execution engine. Using `swaggo` to auto-generate the OpenAPI specification from Go handler annotations keeps the contract co-located with the implementation, eliminating drift and reducing manual maintenance. gRPC adds unnecessary binary-serialization complexity for external clients in an MVP, and GraphQL is unsuited for action-oriented workflow submission.

**Consequences:** Excellent developer experience for client integration. The OpenAPI specification is always consistent with the implementation. Payload parsing relies on JSON, which is slower than Protobuf but entirely sufficient for MVP throughput.

## (e) Containerization & Hosting/Deployment Target

**Decision:** Docker Compose (Local single-node cluster).

**Alternatives Considered:**

1. Docker Compose (Local single-node cluster).
2. Kubernetes (Minikube / Managed K8s).
3. Serverless Functions (AWS Lambda).

**Rationale:** The Scope Ledger constrains MVP horizontal scaling to multiple concurrent processes on a single local cluster. Docker Compose perfectly models a multi-node architecture (spinning up multiple Worker Daemon containers alongside PostgreSQL) with zero cloud infrastructure cost or Kubernetes configuration overhead. It proves the distributed architecture locally within the 60-day timeline.

**Consequences:** Validates the stateless architectural design. Limits physical scale to the host machine's capacity. Deployment to a remote host reuses the same Compose file with the published image, over SSH from the CI pipeline (`12_project_readme_and_installation_guide.md` §6); no managed cloud platform or Kubernetes is used.

## (f) Observability Stack

**Decision:** OpenTelemetry (OTel) Distributed Tracing with Jaeger, supplemented by Structured JSON Logging (`slog`).

**Alternatives Considered:**

1. Structured JSON Logging only.
2. OpenTelemetry to local Prometheus & Grafana.
3. OpenTelemetry Tracing to Jaeger.
4. ELK Stack (Elasticsearch, Logstash, Kibana).

**Rationale:** To visually prove concurrent, distributed execution of branch tasks and maximize portfolio signal, the system maps `workflow_id` to the OTel root Trace ID and wraps individual Task executions in Spans. A local Jaeger container in Docker Compose receives trace data via OTLP. Structured JSON logging (`slog`) supplements tracing for operational debugging. This demonstrates deep observability competency without requiring a full metrics pipeline.

**Consequences:** Adds a Jaeger container to Docker Compose and the `go.opentelemetry.io` SDK dependency. Provides visual proof of distributed execution semantics directly in the Jaeger UI.

## Stack Summary

* **Concurrency:** PostgreSQL Row-Locks (`SKIP LOCKED`) + `LISTEN`/`NOTIFY` reactive task acquisition
* **Language:** Go, minimum Go 1.26 (the `go.mod` `go` directive)
* **API Framework:** `net/http`
* **Datastore:** PostgreSQL, minimum PostgreSQL 18
* **API Paradigm:** RESTful HTTP
* **API Contract:** `swaggo`-generated OpenAPI (code-annotated)
* **Containerization:** Docker
* **Orchestration:** Docker Compose (includes Jaeger)
* **Observability:** OpenTelemetry Distributed Tracing (Jaeger 2) + Structured JSON Logging (`slog`)
* **Graceful Shutdown:** `SIGTERM`/`SIGINT` signal traps with in-flight Task draining
* **Chaos Testing:** Toxiproxy (deterministic network partition simulation), provisioned as a service of the CI chaos-tests job; no test in the repository drives it yet
