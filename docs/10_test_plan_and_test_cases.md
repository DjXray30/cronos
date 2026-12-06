# Test Plan and Test Cases

## 1. Test Strategy

The testing strategy for Cronos strictly targets correctness, distributed concurrency safety, and the deterministic nature of state transitions. Due to the solo-developer constraint, the focus is on high-leverage automated testing utilizing standard Go tooling and containerized integration environments, rather than manual QA.

*   **Unit Testing:** Focuses on pure functions and stateless logic. Key targets include the DAG cycle-detection algorithm (`validate_workflow_graph`), exponential backoff time calculations, strict failure cascading, and payload validation. Implemented using Go's standard `testing` package via table-driven tests.
*   **Integration Testing:** Validates the critical contract between the Go application and the PostgreSQL datastore. Executes against ephemeral databases spun up via Testcontainers. Tests cover atomic SQL transactions, cascading relational updates, the Active Reaper execution, and PostgreSQL `LISTEN`/`NOTIFY` reactive task acquisition.
*   **Concurrency/Race Testing:** Validates strict serializability and prevents double-execution. Employs Go's `goroutines` and `sync.WaitGroup` to intentionally create high-contention scenarios (e.g., Thundering Herd problem) against the `FOR UPDATE SKIP LOCKED` primitive.
*   **API-Contract Testing:** Ensures the REST endpoints comply with the `swaggo`-generated OpenAPI specification. Validates `Idempotency-Key` deduplication, correct HTTP status codes, and UUID format enforcement.
*   **Load/Scale Testing:** Uses load generation tools (e.g., `k6` or `hey`) to simulate N concurrent workers acquiring and committing. Validates the NFR of < 200ms p95 latency under scale, ensuring the system doesn't experience transaction blockages or lock exhaustion.
*   **Chaos Testing (Toxiproxy):** Deterministic, Jepsen-style chaos tests using Toxiproxy to simulate network partitions. Validates lease expiry under partition, fencing token rejection of stale commits, and Active Reaper reclamation under adverse network conditions. Proves strict serializability and recovery semantics mathematically.
*   **Graceful Shutdown Testing:** Validates `SIGTERM`/`SIGINT` signal handling, in-flight Task draining, and heartbeat-derived `context.Context` cancellation behavior.

## 2. Test Cases Matrix

| ID | Category | Preconditions | Steps | Expected Result | Traced ID(s) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **TC-01** | Concurrency / Race | System contains exactly 1 `Eligible` Task. | Spawn N concurrent goroutines to simultaneously execute the `SKIP LOCKED` claim query for the single Task. | Exactly 1 goroutine successfully returns a claimed `lease_token`. (N-1) queries return zero rows. Task state is `Claimed`. | FR-03, NFR-01 |
| **TC-02** | Integration / Lifecycle | Worker A holds a Lease on Task 1. Task 1 is `Claimed`. | 1. Worker A fails to heartbeat. <br>2. Active Reaper executes after Lease expiry. <br>3. Worker B executes `SKIP LOCKED` claim query. | Reaper transitions Task 1 to `Eligible` with `lease_token=NULL`. Worker B successfully claims Task 1 and receives a new `lease_token`. | FR-04, NFR-02 |
| **TC-03** | Integration / Stale Commit | Task 1 was claimed by Worker A, expired, and reclaimed by Worker B. | Worker A attempts database commit transaction using its original, expired `lease_token`. | Transaction fails due to mismatched lease token (0 rows affected). Task remains `Claimed` by Worker B. | FR-06 |
| **TC-04** | Unit / API | No existing workflow. | Client submits `POST /api/v1/workflows` with a JSON payload where Task A depends on Task B, and Task B depends on Task A. | API returns HTTP 400 Bad Request (`cycle-detected`). Database state remains completely unmodified; no partial workflow is inserted. | FR-01 |
| **TC-05** | Integration / Submission | No existing workflow. | Client submits `POST /api/v1/workflows` with a valid, acyclic JSON payload (Task A -> Task B). | API returns HTTP 201 Created. Workflow and Tasks are durably persisted in the Datastore: the Workflow is `Pending`, Task A (no prerequisites) is `Eligible`, Task B is `Pending`, and one `task_eligible` notification for A is delivered. | FR-09, FR-02, FR-13 |
| **TC-06** | Unit / Idempotency | Worker has successfully completed Task 1's external side effect but crashed before commit. | 1. Lease expires. Task 1 reverts to `Eligible`. <br>2. Worker re-claims Task 1 and re-executes the payload. | Re-execution succeeds safely without duplicate data or corruption, relying strictly on the idempotent payload design. | FR-07 |
| **TC-07** | Reserved/Deprecated | | | | |
| **TC-08** | Load / Scale | Database seeded with 10,000 `Eligible` Tasks. (Hardware baseline: standard 2-core GitHub Actions runner) | 1. Execute `EXPLAIN ANALYZE` on atomic claim query. <br>2. Scale up concurrent Workers to 20. | 1. Query planner utilizes Index-Only Scan. <br>2. Claim throughput scales. P95 latency < 200ms. | NFR-03 |
| **TC-09** | Reserved/Deprecated | | | | |
| **TC-10** | Integration / Observability | Worker successfully processes Task A. | Execute Task A and query Jaeger for traces. | OpenTelemetry trace emitted with `workflow_id` mapped to OTel root Trace ID. Task execution wrapped in a child Span. Structured JSON log emitted containing Trace ID and Span ID. | NFR-04 |
| **TC-11** | Unit / Eligibility | Prerequisite Tasks reach Succeeded state. | Worker evaluates DAG. | Dependent tasks are advanced from Pending to Eligible. A `NOTIFY task_eligible` is issued. | FR-02, FR-13 |
| **TC-12** | Integration / Heartbeat | Worker A executes DB lease extension query. | Worker A issues heartbeat with valid lease token. | `expires_at` is extended by `LEASE_TTL_SECONDS`. | FR-05 |
| **TC-13** | Unit / Cascade | Prerequisite Task reaches Failed state. | Worker evaluates DAG. | Dependent tasks are deterministically transitioned to Failed. | FR-11 |
| **TC-14** | Integration / LISTEN-NOTIFY | Worker daemon is idle, listening on `task_eligible` channel. | A Task transitions to `Eligible`, issuing `NOTIFY task_eligible`. | Worker wakes from `LISTEN`, executes `SKIP LOCKED` claim query, and successfully acquires the Task. | FR-13 |
| **TC-15** | Load / Horizontal Scale | Multiple Worker processes deployed. | Concurrently execute workflows and task claims. | System safely handles concurrent transactions without deadlocks or double-execution. | FR-15 |
| **TC-16** | End-to-End / Scale | Submit a 1,000-task DAG with stubbed (zero-latency) worker payloads at the maximum allowed size (256KB). (Hardware baseline: standard 2-core GitHub Actions runner) | Measure total workflow completion time across 5 concurrent workers. | Workflow completes in < 60s, proving Worker DAG evaluation throughput. | NFR-03 |
| **TC-17** | Integration / API | Client generates UUID `123e4567-e89b-12d3-a456-426614174000`. | Client submits two identical `POST /api/v1/workflows` requests concurrently using `123e4567-e89b-12d3-a456-426614174000`. | First request returns 201 Created. Second request returns 200 OK with the existing representation without duplicate submission. | FR-18 |
| **TC-18** | Integration / Retry | Task fails on first attempt. | Worker executes database fail transaction. | Task state becomes `Eligible`, `next_eligible_at` increases via exponential backoff formula. | FR-19 |
| **TC-19** | Reserved/Deprecated | | | | |
| **TC-20** | Reserved/Deprecated | | | | |
| **TC-21** | Integration / Execution | Worker successfully processes Task with a JSON result. | Worker executes direct DB commit transaction including `result_payload`. | Task transitions to `Succeeded` and the `result_payload` is durably persisted in `tasks`. | FR-22 |
| **TC-22** | Integration / API | System is running. | Client calls `GET /api/v1/health`. | API returns 200 OK indicating gateway and DB connectivity are healthy. | FR-23 |
| **TC-23** | Load / Stability | Database `max_connections` is artificially constrained. | Spawn 500 concurrent workers acquiring via `LISTEN`/`NOTIFY` + `SKIP LOCKED`. | System enforces `DB_MAX_OPEN_CONNS` pool limits. Excess requests queue safely or timeout, but database does not crash from connection exhaustion. | NFR-03 |
| **TC-24** | Integration / Execution | Worker fails to process Task. | Worker executes direct DB fail transaction. | Task transitions to `Failed` (or `Eligible` if retries remain), and failure is recorded. | FR-11, FR-19 |
| **TC-25** | Manual Release Validation | Database provisioned with standard autovacuum settings. | Run continuous, high-throughput task claims and commits for 24+ hours locally via Docker Compose. | PostgreSQL autovacuum prevents catastrophic performance degradation of `SKIP LOCKED` index scans; p95 claim latency remains stable. | NFR-03 |
| **TC-26** | Integration / Workflow State | All child tasks for a Workflow succeed, or a child task permanently fails. | Worker executes final task transition. | The parent Workflow state automatically transitions to Succeeded or Failed based on the terminal states of its child tasks. | FR-24 |
| **TC-27** | Unit / API | No existing workflow. | Client submits `POST /api/v1/workflows` with a JSON payload where Task A declares a dependency on Task C, which does not exist in the payload. | API returns HTTP 400 Bad Request (`invalid-graph`). Database state remains completely unmodified. | FR-01 |
| **TC-28** | Chaos / Toxiproxy | Worker A holds a Lease on Task 1. Toxiproxy proxy sits between Worker A and PostgreSQL. | 1. Inject network partition via Toxiproxy (sever Worker A ↔ DB connectivity). <br>2. Worker A's heartbeat fails; heartbeat-derived `context.Context` is cancelled. <br>3. Lease expires. Active Reaper reverts Task 1 to `Eligible`. <br>4. Worker B claims and completes Task 1. <br>5. Remove Toxiproxy partition. <br>6. Worker A attempts stale commit. | Worker A's commit is rejected (0 rows affected, fencing token mismatch). Task 1 is `Succeeded` via Worker B. Zero double-execution. | NFR-01, NFR-02, NFR-09 |
| **TC-29** | Chaos / Toxiproxy | Worker A holds a Lease on Task 1. Toxiproxy configured with latency injection. | 1. Inject 5s latency on Worker A ↔ DB connection via Toxiproxy. <br>2. Worker A's heartbeat times out. <br>3. Verify heartbeat-derived `context.Context` cancels the in-flight payload. | Payload execution is terminated. Worker A does not attempt a stale commit. Lease naturally expires and is reclaimed. | NFR-09, NFR-10 |
| **TC-30** | Integration / Graceful Shutdown | Worker is executing a Claimed Task. | Send `SIGTERM` to Worker process. | Worker stops accepting new claims, waits for in-flight Task execution to complete (up to `SHUTDOWN_TIMEOUT_SECONDS`), commits the result, and exits cleanly. | NFR-10 |
| **TC-31** | Integration / Graceful Shutdown | Worker is executing a long-running Task exceeding `SHUTDOWN_TIMEOUT_SECONDS`. | Send `SIGTERM` to Worker process. | Worker stops accepting new claims, waits `SHUTDOWN_TIMEOUT_SECONDS`, then force-exits. Task lease expires and is reclaimed by Active Reaper. | NFR-10 |
| **TC-32** | Integration / Resilient HTTP | Worker executes outgoing webhook to a downstream service. | 1. Downstream service returns HTTP 503 on first 2 attempts. <br>2. Downstream service returns HTTP 200 on 3rd attempt. | Worker retries with jittered exponential backoff. `Idempotency-Key` header is injected on all attempts. Task eventually succeeds. | NFR-09 |
| **TC-33** | Integration / Resilient HTTP | Worker executes outgoing webhook; heartbeat-derived context cancelled mid-request. | 1. Simulate heartbeat failure during outgoing HTTP call. <br>2. `context.Context` is cancelled. | Outgoing HTTP request is immediately aborted. Worker does not attempt commit. | NFR-09, NFR-10 |
| **TC-34** | Chaos / Toxiproxy | Worker is idle. Toxiproxy sits between Worker and DB. | 1. Sever `LISTEN` connection via Toxiproxy. <br>2. Insert `Eligible` Task directly into DB. <br>3. Wait 30s. | The 30s fallback sweep successfully acquires and executes the Task despite the dropped `LISTEN` connection. | NFR-11 |
| **TC-35** | E2E / Smoke | System is completely shut down. | 1. Run `docker compose up -d`. <br>2. Poll `GET /api/v1/health` until 200 OK. <br>3. Submit test workflow via `POST /api/v1/workflows`. <br>4. Assert success. | Topology boots correctly. Workflow executes successfully end-to-end. | NFR-07 |
| **TC-36** | Integration / Traceability | Worker successfully claims a Task. | Worker executes `SKIP LOCKED` claim query providing its unique `worker_id`. | Task transitions to `Claimed`, and the `worker_id` column is populated with the acquiring Worker's identity. | FR-25 |
| **TC-37** | Load / Isolation | Database connection pools are segregated (heartbeat pool vs. acquisition pool). | Spawn 500 concurrent workers acquiring via `LISTEN`/`NOTIFY` + `SKIP LOCKED` while Worker A attempts to heartbeat an existing lease. | Peak acquisition contention exhausts the primary acquisition pool, but Worker A's heartbeat successfully executes via the dedicated micro-pool without timeout or lease expiration. | FR-05, NFR-03 |
| **TC-38** | Load / Scale | Active Reaper embedded in every Worker Daemon. | Provision 50+ concurrent workers and measure PostgreSQL CPU utilization and `pg_stat_activity` lock wait times. | `SKIP LOCKED` reaper query remains efficient under high baseline contention without causing a "thundering herd" or severe lock contention. | NFR-03 |
| **TC-39** | Integration / API | Workflow is durably persisted. | Client calls `GET /api/v1/workflows/{id}` with the Workflow ID. | API returns HTTP 200 OK with the full Workflow state and constituent Task states matching the Datastore. | FR-10 |
| **TC-40** | Load / Scale | Deploy 10 Workers. Submit 100 Highly-Eligible Tasks continuously for 2 hours. | Run continuous claim and commit cycle via a load generator or script. Monitor database logs and Jaeger traces. | Zero double-execution faults are observed during the 2-hour stress test. | NFR-12 |
| **TC-41** | Unit / Entrypoint | System compiled as single binary. | Execute `go run cmd/cronos/main.go --role=api`. | Process starts, logs "starting cronos" with role "api", and runs until terminated. | FR-001, FR-002, FR-003, SC-001 |
| **TC-42** | Unit / Entrypoint | System compiled as single binary. | Execute `go run cmd/cronos/main.go --role=worker`. | Process starts, logs "starting cronos" with role "worker", and runs until terminated. | FR-001, FR-002, FR-003, SC-002 |
| **TC-43** | Unit / Entrypoint | System running in either API or Worker role. | Send `SIGINT` or `SIGTERM` to process. | Process logs shutdown signal and exits cleanly with code 0. | FR-005, FR-006, SC-003 |
| **TC-44** | Unit / Entrypoint | System compiled as single binary. | Execute without flag or with invalid role (e.g., `--role=invalid`). | Process rejects input, prints error and valid options to stderr, and exits with non-zero code. | FR-004, SC-004 |
| **TC-45** | Integration / DB Connection | `DATABASE_URL` environment variable is set to a reachable PostgreSQL instance. | Execute integration tests in `internal/db`. | Two distinct connection pools (Main and Heartbeat) are successfully initialized, correctly configured (MaxOpenConns), and verified via `PingContext`. | FR-001, FR-002, FR-003, FR-004, SC-001 |
| **TC-46** | Integration / DB Shutdown | Two connection pools are initialized and open. | Execute `Close()` on the `Pools` struct. | Both pools are safely closed. Subsequent `PingContext` calls on either pool return errors. | FR-005, SC-003 |
| **TC-47** | Unit / API | A test handler that reads the full body, wrapped by `BodySizeLimiter` alone (step 1) and by the full API Gateway handler chain on a loopback server (step 2). | 1. Send a body of exactly 268,435,456 bytes. <br>2. Send a body of 268,435,457 bytes. | 1. The full body is read successfully. <br>2. The read fails with a "request body too large" error after at most 268,435,456 bytes, and the server closes the connection. | FR-27 |
| **TC-48** | Unit / API | Full API Gateway handler chain on a loopback server with health, unregistered-path and wrong-method routes (steps 1, 3, 4), and `RequestIDInjector` alone (steps 2–4). | 1. Send requests yielding 200, 503, 404 and 405. <br>2. Send 1,000 sequential requests. <br>3. Read `RequestIDFromContext` in a test handler. <br>4. Send a request with a Client-supplied `X-Request-ID`. | 1. Every response carries `X-Request-ID` holding a lowercase v4 UUID. <br>2. All 1,000 IDs are distinct. <br>3. The context value equals the response header. <br>4. The Client-supplied value is ignored: it is never echoed in the response and never appears in the request log entries. | NFR-04 |
| **TC-49** | Unit / API | API Gateway handler chain with an in-memory structured log sink. | 1. Send requests yielding 200, implicit 200, 404, 405 and 503. <br>2. Send a request with a query string, an `Authorization` header and a body. | 1. Exactly one `request started` (method, path, request_id) and one `request completed` (method, path, status, duration, request_id) entry per request; both share the response's `X-Request-ID`; logged status equals the status received. <br>2. `path` excludes the query string; no header values, query string or bodies appear in the log. | NFR-04 |
| **TC-50** | Unit / Validator | `workflow.ValidateGraph` called on in-memory Task definitions; no Datastore. | 1. Validate 10,000 independent Tasks. <br>2. Validate 10,001 independent Tasks. <br>3. Validate 10,001 Tasks that also contain a cycle and a dangling reference. <br>4. Validate a 9,999-way fan-in and a 9,999-way fan-out (10,000 Tasks each). | 1. Accepted. <br>2. Rejected as maximum node count exceeded; the message states 10000 and 10001. <br>3. Rejected as maximum node count exceeded (checked first). <br>4. Both accepted. | FR-01 |
| **TC-51** | Unit / Validator | `workflow.ValidateGraph` called on in-memory Task definitions; no Datastore. | 1. Validate a 50-Task chain. <br>2. Validate a 51-Task chain submitted forward, reversed and shuffled with a fixed seed. <br>3. Validate Task X that depends on a root and on the end of a 50-Task chain from that same root. <br>4. Validate a 10,000-Task chain submitted root-first. <br>5. Validate the same chain submitted leaf-first, which drives the cycle DFS 10,000 calls deep, under `-race`. | 1. Accepted. <br>2. Each rejected as maximum DAG depth exceeded; the message states 50. <br>3. Rejected, naming X. <br>4. Rejected, naming the 51st Task. <br>5. Rejected without stack exhaustion, naming the first-listed Task. | FR-01 |
| **TC-52** | Unit / Validator | `workflow.ValidateGraph` called on in-memory Task definitions; no Datastore. | 1. Validate an empty Workflow. <br>2. Validate two Tasks sharing ID X. <br>3. Validate Task A listing prerequisite B twice. <br>4. Validate Task B listing prerequisite `A` when only `a` exists. | 1–4. Each is rejected as invalid graph. <br>2. The message names X. <br>3. The message names A and B. <br>4. The message names B and A (identifiers are case-sensitive). | FR-01 |
| **TC-53** | Unit / Validator | `workflow.ValidateGraph` called on in-memory Task definitions; no Datastore. | 1. Validate inputs whose identifiers contain control characters. <br>2. Validate inputs with several violations of the same check (duplicate IDs, dangling and repeated prerequisites, two cycles, two Tasks deeper than 50). <br>3. Validate accepted and rejected inputs and compare each input with a copy taken before the call. <br>4. Validate the same input 100 times. <br>5. Validate one shared accepted input and one shared rejected input from 16 goroutines concurrently under `-race`. | 1. Identifiers are quoted and control characters escaped. <br>2. Reporting rules (a)–(d) name the expected Task. <br>3. The input is unchanged. <br>4. Identical outcome and message every time. <br>5. Every goroutine terminates and reports an outcome and message identical to the single-call result. | FR-01 |
| **TC-54** | Integration / Store | `workflow.Store.Insert` against a per-test schema built from `migrations/`; the caller has run `workflow.ValidateGraph`. Test-only fault triggers raise or pause on marker Tasks and edges. | 1. Insert a two-Task Workflow (B depends on A) through the pool. <br>2. Insert inside a caller transaction, then roll back; repeat and commit. <br>3. Insert a 10,000-Task parallel-chain Workflow, a dense Workflow (10 layers × 1,000 Tasks, 90,000 edges) and a Task whose identifier is 255 multibyte code points. <br>4. Inject a failure on the first, a middle and the last Task and on an edge, through the pool and through a caller transaction. <br>5. Pause an insertion inside the Datastore and cancel its context, through the pool and through a caller transaction. <br>6. Submit each invalid-input class (no Tasks, duplicate or unknown identifiers, repeated prerequisites, unstorable identifiers or payloads) with a recording handle and with a live caller transaction. <br>7. Count Datastore round trips for N = 50, 1,000 and 10,000. <br>8. Time insertions of 1,000 and 10,000 Tasks (fan-in and parallel chains, 1 KiB payloads). | 1. One `Pending` Workflow, two `Pending` Tasks with `attempt_count = 0` and absent Lease fields, one edge; the returned Workflow equals the stored rows. <br>2. Rollback leaves zero rows; commit makes all rows visible together. <br>3. All Tasks and edges are stored; the identifier reads back verbatim. <br>4. The injected fault is returned as a Datastore failure and zero rows remain; inside a caller transaction the next statement fails with `25P02` and the caller must roll back. <br>5. The error matches the context's error and zero rows remain. <br>6. Rejected as invalid input before any Datastore access, naming the offending identifiers; a caller transaction stays usable. <br>7. The count is the same for every N. <br>8. SC-003 timing is a reported, non-merge-blocking measurement. Its evidence record is the FR-027 CI step log, with medians marked met or missed against their targets. | FR-09; 009/FR-008, 009/FR-009, 009/FR-012, 009/SC-001, 009/SC-003 |
| **TC-55** | Integration / Store | A Workflow with idempotency key K is stored in a per-test schema. | 1. Insert again with K and a different Task list through the pool. <br>2. Insert again with K inside a caller transaction, then look up K in that transaction and commit. <br>3. Start 50 concurrent insertions with one new key, each with distinct Tasks. <br>4. Look up K and an unknown key. | 1. Rejected as a duplicate idempotency key; no row changes. <br>2. Rejected as a duplicate; the lookup returns the existing Workflow and the transaction commits cleanly. <br>3. Exactly 1 succeeds and 49 are rejected as duplicates; only the winner's Workflow, Tasks and edges exist. <br>4. K returns the Workflow the original insertion returned; the unknown key is not found. | FR-18; 009/FR-010, 009/SC-002 |
| **TC-56** | Integration / Store | A Workflow is stored in a per-test schema; Task states, Lease fields and result payloads are set directly with SQL. | 1. Read the Workflow by identifier and by idempotency key. <br>2. Read an unknown identifier and a malformed one. <br>3. Read a Workflow whose Task names differ in case, accents and script, inserted in shuffled order, five times. <br>4. Read inside an uncommitted caller transaction that inserted the Workflow, and through the pool. <br>5. While a writer transaction changes a Task state, another Task's result payload and the Workflow Status, read before and after its commit, through the pool and through a caller transaction opened before the commit. | 1. Both reads return every Workflow and Task column, identically; absent nullable fields are absent, a stored JSON `null` result is distinguishable from an absent one, and the stored Workflow Status is returned verbatim. <br>2. Not found; the malformed identifier is a Datastore failure. <br>3. Tasks come back in code-point order of their names every time. <br>4. Visible inside the transaction, not found through the pool. <br>5. Snapshot consistency is verified by construction (single statement, asserted by a unit test counting one query per read) and by a deterministic MVCC visibility check: a concurrent uncommitted writer is invisible, and after its commit all of its changes are visible together. | FR-10, FR-22; 009/FR-006, 009/FR-013..009/FR-016, 009/SC-004 |
| **TC-57** | Integration / Store | One `Pending` Task is seeded per case in a per-test schema; a dedicated connection listens on `task_eligible`. | 1. Transition `Pending→Eligible` through the pool and inside a caller transaction; transition `Pending→Failed`. <br>2. Request each pair S-05 rejects and each pair into or out of `Claimed`. <br>3. Request `Pending→Eligible` for a Task already `Eligible`, for an unknown Task and for a malformed identifier. <br>4. Transition a Task whose every column is populated. <br>5. Roll back a caller transaction that transitioned `Pending→Eligible`. <br>6. Start 20 concurrent `Pending→Eligible` transitions of one Task. | 1. State changes; `updated_at` is the transaction timestamp; exactly one `task_eligible` notification carrying the Task id is delivered on commit for `→Eligible`, none for `→Failed`. <br>2. Refused with the S-05 or Lease-bound kind without Datastore access; the row is unchanged. <br>3. State conflict, not found, and a Datastore failure respectively. <br>4. Only `state` and `updated_at` change. <br>5. No notification; the Task stays `Pending`. <br>6. Exactly 1 succeeds, 19 report a state conflict, and exactly one notification is delivered. | FR-02, FR-11, FR-13; 009/FR-018..009/FR-020, 009/SC-005, 009/SC-006 |
| **TC-58** | Integration / API | No existing workflow. | Submit a Workflow whose single Task payload is exactly 262,144 bytes, then one whose payload is 262,145 bytes, each with a new `Idempotency-Key`. | The 262,144-byte submission returns 201 Created. The 262,145-byte submission returns HTTP 400 (`bad-request`) naming the Task and the limit; nothing is written for its key. | FR-26; 010/FR-010 |
| **TC-59** | Unit + Integration / API | A stored Workflow exists under key K. | Submit, with a new key and with K: a missing, repeated or malformed `Idempotency-Key`; an empty, non-JSON, non-object or trailing-data body; wrong-type, unknown-field, omitted or `null` `tasks`; an empty `id`; raw invalid UTF-8; an identifier or prerequisite with an unpaired surrogate escape; a payload nested more than 10,000 levels deep; a repeated member name in the top-level object or a Task object; case-variant names such as `"Tasks"` and `"ID"`. | Each returns HTTP 400 (`bad-request`) with a message naming the field or Task, never echoing input bytes; unpaired surrogates are rejected, not coerced to U+FFFD. Nothing is written, no notification is delivered and the Workflow under K is unchanged. | FR-18, FR-09; 010/FR-002..010/FR-006 |
| **TC-60** | Unit + Integration / API | No existing workflow. | Submit, each with a new key: an empty `tasks` list; a duplicate identifier; a repeated prerequisite; 10,001 Tasks; a 51-Task chain; a Task listing itself as a prerequisite; an identifier of 255 multibyte code points; one of 256; an unstorable payload. | Empty list, duplicate, repeated prerequisite, node-count and depth violations return HTTP 400 (`invalid-graph`); the self-prerequisite returns HTTP 400 (`cycle-detected`); the 255-code-point identifier returns 201 Created and is read back verbatim; the 256-code-point identifier and the unstorable payload return HTTP 400 (`bad-request`). Nothing is written for any rejected submission. | FR-01; 010/FR-009, 010/FR-010, 010/FR-013 |
| **TC-61** | Unit / API | No existing workflow. | Submit a Workflow that has both a cycle and an oversized payload; then one with an oversized payload on its fifth Task and an unstorable identifier on its first. | The first returns HTTP 400 (`cycle-detected`); the second returns HTTP 400 (`bad-request`) for the payload size: graph checks precede payload size, which precedes storability. | FR-01, FR-26; 010/FR-010 |
| **TC-62** | Integration / API | A Workflow is stored under key K; a connection listens on `task_eligible`. | Resubmit K with the same body, and with a different Task list. | Each returns HTTP 200 OK with the stored Workflow as it currently is; no row is written and no `task_eligible` notification is delivered. | FR-18; 010/FR-008, 010/FR-012 |
| **TC-63** | Unit + Integration / API | The Datastore is unavailable or failing. | Submit a valid Workflow. | HTTP 500 with the `internal-error` envelope and a generic message containing no internal detail; the response carries an `X-Request-ID`, and exactly one error log entry with the same request ID records the cause. | FR-09, NFR-04; 010/FR-013, 010/FR-014 |
| **TC-64** | Unit / API | No existing workflow. | Submit a body of 268,435,457 bytes with a valid, a missing and a malformed `Idempotency-Key`. | Each returns HTTP 413 with the `bad-request` envelope; the submission service is never called and nothing is written, whatever the header or content. | FR-27; 010/FR-005, 010/FR-005a |

**Store coverage (S-09).** The store portions of TC-05, TC-17, TC-21 (read side) and TC-39 are covered by S-09 (`internal/workflow/store*_test.go`, `internal/task/store*_test.go`) through TC-54..TC-57; their HTTP and commit portions remain with later slices.

**Validator unit-test labels (S-08).** The validator's unit tests in `internal/workflow/validator_test.go` carry these labels: TC-U-003 → TC-04 and TC-U-004 → TC-27 (validator portion only; the HTTP 400 and unmodified-Datastore portions remain with the submission handler slice), TC-U-005 → TC-50 and TC-U-006 → TC-51.

**Submission endpoint labels (S-10).** The HTTP integration tests in `internal/workflow/submission_integration_test.go` carry these labels: TC-I-001 → TC-05, TC-I-002 → TC-17, TC-I-003 → TC-04 and TC-I-004 → TC-27. They cover the HTTP and unmodified-Datastore portions that S-08 and S-09 left to this slice, including TC-27's HTTP portion.

## 3. Performance Baseline Script (k6)

The following `k6` script provides a reproducible baseline for NFR-03 (latency under scale), simulating Workflow submissions. Execute this within the GitHub Actions runner (standard 2-core hardware baseline).

```javascript
import http from 'k6/http';
import { check, sleep } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

export const options = {
  vus: 100, // Virtual Users
  duration: '30s',
  thresholds: {
    http_req_duration: ['p(95)<200'], // NFR-03: p95 latency < 200ms
  },
};

export default function () {
  const payload = JSON.stringify({
    tasks: [{ id: `t_${__VU}_${__ITER}`, payload: {} }]
  });
  
  const headers = { 
    'Content-Type': 'application/json',
    'Idempotency-Key': uuidv4()
  };
  
  const res = http.post('http://localhost:8080/api/v1/workflows', payload, { headers });
  
  check(res, {
    'is status 201': (r) => r.status === 201,
  });
  sleep(0.1);
}
```

## 4. Native Go Benchmark for Concurrent Acquisition and Commit

The following native Go benchmark strictly validates the < 200ms latency NFR (NFR-03) for the core `SKIP LOCKED` task acquisition and commit cycles under concurrent load. This runs directly against a seeded test database.

```go
func BenchmarkConcurrentClaimAndCommit(b *testing.B) {
	// Setup: Seed database with b.N Eligible tasks
	db := setupSeededDB(b, b.N)
	defer db.Close()

	b.ResetTimer()
	
	// Simulate highly concurrent Workers
	b.RunParallel(func(pb *testing.PB) {
		workerID := uuid.New().String()
		for pb.Next() {
			start := time.Now()
			
			// 1. Claim Task
			task, err := claimTask(db, workerID)
			if err != nil {
				b.Fatalf("Claim failed: %v", err)
			}
			
			// 2. Commit Task
			err = commitTask(db, task.ID, task.LeaseToken, workerID)
			if err != nil {
				b.Fatalf("Commit failed: %v", err)
			}
			
			duration := time.Since(start)
			if duration > 200*time.Millisecond {
				b.Errorf("Latency exceeded 200ms NFR: %v", duration)
			}
		}
	})
}
```
