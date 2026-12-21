# Technical Design Document

## 1. Cycle-Detection and Malformed-Graph Rejection (FR-01)

At submission time, the API Gateway must validate that the provided dependency graph is a Directed Acyclic Graph (DAG). `ValidateGraph` in `internal/workflow/validator.go` does it, checking in a fixed order and stopping at the first failure: node count, then graph structure, then cycles, then depth.

```go
// maxNodeCount is the most Tasks a Workflow may contain.
const maxNodeCount = 10_000

// maxDAGDepth is the longest allowed prerequisite chain, counted in Tasks (not edges).
const maxDAGDepth = 50

// ValidateGraph checks a submitted Workflow in a fixed order and stops at the first failure:
// node count -> graph structure -> cycle -> max depth.
func ValidateGraph(tasks []TaskDefinition) error {
	if len(tasks) > maxNodeCount {
		return fmt.Errorf("workflow has %d tasks, exceeding the limit of %d: %w", len(tasks), maxNodeCount, ErrMaxNodeCountExceeded)
	}
	prereqs, err := buildPrerequisiteGraph(tasks)
	if err != nil {
		return err
	}
	if i, found := findCycle(prereqs); found {
		return fmt.Errorf("task %q is on a dependency cycle: %w", tasks[i].ID, ErrCycleDetected)
	}
	if i, found := findTaskBeyondMaxDepth(prereqs); found {
		return fmt.Errorf("task %q is more than %d tasks deep: %w", tasks[i].ID, maxDAGDepth, ErrMaxDepthExceeded)
	}
	return nil
}
```

`buildPrerequisiteGraph` rejects, in submission order, a Workflow with no Tasks, a duplicate Task ID, a prerequisite naming an unknown Task, and a prerequisite listed twice by one Task; a self-reference passes this step and is rejected as a cycle. `findCycle` is a three-color depth-first search:

```go
// findCycle runs three-color depth-first search on prereqs for a directed cycle.
// Returns (i, true) for the first Task i reached that is still visiting, or (0, false) if acyclic.
func findCycle(prereqs [][]int) (int, bool) {
	state := make([]visitState, len(prereqs))

	// Recursion depth is bounded by the Task count, which the node-count
	// check caps at maxNodeCount (R-05).
	var visit func(i int) (int, bool)
	visit = func(i int) (int, bool) {
		state[i] = visiting
		for _, j := range prereqs[i] {
			switch state[j] {
			case visiting:
				return j, true
			case unvisited:
				if c, found := visit(j); found {
					return c, true
				}
			case visited:
				// Already fully explored: no cycle runs through it.
			}
		}
		state[i] = visited
		return 0, false
	}

	for i := range prereqs {
		if state[i] == unvisited {
			if c, found := visit(i); found {
				return c, true
			}
		}
	}
	return 0, false
}
```

`findTaskBeyondMaxDepth` computes each Task's depth with Kahn's algorithm, counting a chain in Tasks rather than edges, and reports the first Task deeper than `maxDAGDepth`.

**Correctness Argument:**
This algorithm leverages Depth-First Search (DFS) with a recursion stack tracker (the `visiting` state). In directed graphs, a cycle exists if and only if a DFS traversal encounters a back-edge (a node currently in the active recursion stack). Because a Workflow MUST NOT exceed 10,000 Tasks (`maxNodeCount`) and its prerequisite chains MUST NOT exceed 50 Tasks (`maxDAGDepth`), which also bounds the recursive cascade of §7, this O(V + E) evaluation executes synchronously and deterministically rejects cycles and oversized graphs before anything is written to the Datastore. The resulting status codes and error codes are in §12.

## 2. Eligibility Computation and Incremental Recomputation (FR-02, FR-09, FR-24)

To avoid scanning the entire graph constantly, Task eligibility is dynamically evaluated using relational graph edges and `NOT EXISTS` lookups.

```sql
-- Executed as a single read-committed transaction on the Heartbeat pool when Task A transitions to Succeeded
BEGIN;

-- 1. Mark the current task as succeeded and release its lease ($1 = result, $2 = Task id, $3 = Lease token, $4 = Worker identity)
UPDATE tasks
SET state = 'Succeeded', lease_token = NULL, result_payload = $1
WHERE id = $2 AND lease_token = $3 AND worker_id = $4 AND expires_at > NOW();

-- Only if step 1 matched exactly one row: lock the Task's Workflow row ($1 = Task id from here on)
SELECT id FROM workflows
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)
FOR NO KEY UPDATE;

-- 2. Transition newly eligible tasks and issue NOTIFY
WITH newly_eligible AS (
    UPDATE tasks t
    SET state = 'Eligible'
    WHERE t.state = 'Pending'
      AND t.id IN (SELECT dependent_id FROM task_edges WHERE prereq_id = $1)
      AND NOT EXISTS (
        SELECT 1 FROM task_edges e
        JOIN tasks pt ON e.prereq_id = pt.id
        WHERE e.dependent_id = t.id AND pt.state != 'Succeeded'
      )
    RETURNING t.id
)
SELECT pg_notify('task_eligible', id::text) FROM newly_eligible;

-- 3. Evaluate Workflow Completion
UPDATE workflows
SET status = 'Succeeded', updated_at = NOW()
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)
  AND NOT EXISTS (
    SELECT 1 FROM tasks WHERE workflow_id = (SELECT workflow_id FROM tasks WHERE id = $1) AND state != 'Succeeded'
  );

COMMIT;
```

The success commit (`successCommitStatement`, step 1, also shown in §5) and the three statements after it are `internal/worker/committer.go` and `internal/worker/dag_evaluator.go` (`workflowLockStatement`, `eligibilityStatement`, `workflowCompletionStatement`). If step 1 matches 0 rows (Lease lost), the transaction is rolled back and none of the later statements runs.

**Correctness Argument:**
By translating the DAG edges into a flat relational counter system, the state transitions are computed incrementally. The ACID transaction guarantees that the success of a prerequisite and the unlock of its dependents occur atomically. If the transaction crashes midway, PostgreSQL rolls it back, preventing dangling state inconsistencies. The Workflow-row lock makes the evaluations of one Workflow run one at a time: without it, two success commits in the same Workflow could each read the other's Task as unfinished, because their `NOT EXISTS` checks read without locking, and neither would unlock a shared dependent or complete the Workflow. Because each read-committed statement takes a fresh snapshot, the statements after the lock see every commit that held it earlier. Locks are always taken in the order: the committed Task's row, then its Workflow row, then the dependents' rows; the terminal-failure commit (§6, §7) follows the same order, so the two cannot deadlock.

**Submission-Time Promotion:**
The incremental recomputation above fires only when a prerequisite succeeds, so it can never reach a Task that has no prerequisites. Those Tasks are promoted at submission instead: in the same transaction that inserts the Workflow, its Tasks and its edges, the API Gateway runs one statement that moves every `Pending` Task of the new Workflow with no `task_edges` row as dependent to `Eligible`, and issues one `pg_notify('task_eligible', id::text)` per moved Task. The notifications are delivered only if the submission commits, so a Worker never sees a Task of a Workflow that is not yet durable. Tasks with prerequisites stay `Pending` until the recomputation above unlocks them.

## 3. Atomic Claim Operation (FR-03, FR-13)

Workers pull Tasks from the Datastore using PostgreSQL's row-level locking primitives.

```sql
BEGIN;

WITH selected_task AS (
    SELECT id 
    FROM tasks 
    WHERE state = 'Eligible' 
      AND (next_eligible_at IS NULL OR next_eligible_at <= NOW())
    ORDER BY created_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
UPDATE tasks 
SET state = 'Claimed',
    worker_id = $1,
    lease_token = $2,
    expires_at = NOW() + ($3 * INTERVAL '1 second'),
    attempt_count = attempt_count + 1
WHERE id = (SELECT id FROM selected_task)
RETURNING id, payload, lease_token, attempt_count, workflow_id;

COMMIT;
```

**Race-Condition Argument:**
The `SELECT ... FOR UPDATE` acquires an exclusive lock on the fetched row. The crucial `SKIP LOCKED` clause instructs concurrent transactions to immediately ignore rows currently locked by other transactions, rather than waiting for the lock to release. Therefore, if Worker A and Worker B query simultaneously, Worker A locks Row 1, and Worker B instantly bypasses Row 1 to lock Row 2. It is mechanically impossible for two callers to receive the same row, strictly guaranteeing single-ownership.

## 4. Lease Renewal and Expiry Handling (FR-04, FR-05)

**Renewal:**
```sql
UPDATE tasks 
SET expires_at = NOW() + ($1 * INTERVAL '1 second')
WHERE id = $2 AND lease_token = $3 AND worker_id = $4;
```

**Expiry Enforcement:**
Expiry is enforced by an **Active Reaper** (a background goroutine running in every Worker), *not* lazily on read. Every `REAPER_INTERVAL_SECONDS`, one reap pass on the Main pool runs this statement (`expiryEnforcementStatement`, `internal/worker/reaper.go`); a step that changes exactly 1,000 Tasks may have left more behind, so the pass runs another step at once. All Workers run it concurrently; `SKIP LOCKED` keeps two from reaping the same Task.

```sql
WITH expired_tasks AS (
    SELECT id FROM tasks
    WHERE state = 'Claimed' AND expires_at < NOW()
    ORDER BY expires_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1000
),
reaped_tasks AS (
    UPDATE tasks
    SET state = 'Eligible',
        lease_token = NULL,
        worker_id = NULL
    WHERE id IN (SELECT id FROM expired_tasks)
    RETURNING id
)
SELECT pg_notify('task_eligible', id::text) FROM reaped_tasks;
```

The `UPDATE` is a `WITH` item so that `pg_notify` can read the ids it returns. The statement runs alone in an implicit transaction, so the row changes and their notifications commit together or not at all.

**Justification:** Lazy expiration on read requires the Worker's pull query to hunt for `expires_at < NOW()`. However, mixing new Tasks with expired Tasks complicates the retry/backoff logic. By using an Active Reaper, the system guarantees a distinct state transition from `Claimed` back to `Eligible`, ensuring all telemetry and state-machine rules trigger predictably. A reaped Task keeps its `attempt_count` and gets no backoff.
**Clock-Skew Tolerance:** Both the renewal and the reaper queries rely exclusively on `NOW()`, which is evaluated on the PostgreSQL server. Because Workers never assert their local time, distributed clock-drift across Worker nodes is rendered irrelevant. The renewal matches only the Task id, Lease token and Worker identity, not `state` or `expires_at`, so a lapsed Lease that no Reaper has reclaimed yet is still renewed by its holder.

## 5. Commit-Time Lease Revalidation (FR-06, FR-22)

```sql
UPDATE tasks
SET state = 'Succeeded', 
    lease_token = NULL,
    result_payload = $1
WHERE id = $2 
  AND lease_token = $3 
  AND worker_id = $4
  AND expires_at > NOW();
```

**Correctness Argument:**
This is an optimistic concurrency control mechanism. If a Worker is slow (e.g., GC pause, network partition) and its Lease expires, the Active Reaper clears the `lease_token` and `worker_id` and sets the state to `Eligible`. When the stale Worker finally issues the commit `UPDATE`, the `WHERE` clause fails on several fronts: `expires_at > NOW()` is false, and `lease_token = $3` and `worker_id = $4` are false. PostgreSQL updates exactly 0 rows. The Worker checks the affected row count, sees 0, and safely discards its local success state, honoring the fact that another Worker has taken ownership.

**Connection Pool Segregation:** To prevent connection pool exhaustion under load from blocking Worker heartbeats and commits (which would lead to false Lease expirations), the Worker daemon segregates its connection pools. A dedicated pool of 5 connections (the Heartbeat pool, `internal/db/pool.go`) is reserved strictly for heartbeat and commit transactions, isolated from the Main pool (`DB_MAX_OPEN_CONNS`) used for claims. The Active Reaper and the BackoffScheduler use the Main pool, and the `LISTEN` connection is opened separately (§8), so the Heartbeat pool remains unblocked.

## 6. Retry, Backoff Policy, and Poison-Task Handling (FR-19, FR-11, FR-24)

When a Task's webhook fails (a permanent or a transient failure, treated alike), the Worker chooses the write by `attempt_count`, which already includes the current claim (`chooseCommit`, `internal/worker/committer.go`). While `attempt_count` is below `MAX_TASK_ATTEMPTS`, it commits a retry; at or above `MAX_TASK_ATTEMPTS`, a terminal failure. A cancelled execution commits nothing. The statements, as declared in the code:

```go
// internal/worker/committer.go
const retryCommitStatement = `UPDATE tasks
SET state = 'Eligible',
    lease_token = NULL,
    worker_id = NULL,
    next_eligible_at = NOW() + ($4 * INTERVAL '1 minute')
WHERE id = $1 AND lease_token = $2 AND worker_id = $3 AND expires_at > NOW()`

const notifyEligibleStatement = `SELECT pg_notify('task_eligible', $1)`

const terminalCommitStatement = `UPDATE tasks SET state = 'Failed', lease_token = NULL
WHERE id = $1 AND lease_token = $2 AND worker_id = $3 AND expires_at > NOW()`

// internal/worker/dag_evaluator.go
const workflowFailureStatement = `UPDATE workflows SET status = 'Failed', updated_at = NOW()
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)`
```

**Retry commit:** one read-committed transaction on the Heartbeat pool runs `retryCommitStatement` with `$4` = 2^`attempt_count` minutes. If it matches exactly one row, the transaction runs `notifyEligibleStatement` and commits, so the notification is delivered only if the commit succeeds; 0 rows means the Lease was lost and the transaction is rolled back with no notification. The Task stays `Eligible` with a future `next_eligible_at`, which the claim query (§3) skips until it passes.

**Backoff limit:** 2^`attempt_count` minutes is exact and fits a `TIMESTAMPTZ` only for `attempt_count` 1 to 37 (`maxBackoffExponent`, `internal/worker/committer.go`); it is an overflow limit, not a cap, and the Worker never rounds it. A retry commit with `attempt_count` 38 or above fails before it touches the Datastore and is logged as commit outcome `failed`; the Task stays `Claimed` until its Lease expires and the Active Reaper returns it to `Eligible` without a backoff. Each later claim fails the same way until `attempt_count` reaches `MAX_TASK_ATTEMPTS` and the terminal commit applies. This happens only when `MAX_TASK_ATTEMPTS` is above 38, which configuration accepts (it requires only a value above 0).

**Terminal commit:** one read-committed transaction on the Heartbeat pool runs `terminalCommitStatement`. Only if it matched exactly one row, the transaction then takes the Workflow-row lock of §2, runs the cascade of §7, and runs `workflowFailureStatement`, then commits; 0 rows (Lease lost) rolls back and nothing cascades. Locks follow §2's order. Nothing is notified.

**Distinction:** A Task that has never been claimed sits in `Pending` or `Eligible` with `attempt_count = 0`, and every claim increments `attempt_count`. A Task reaches `Failed` through its own executions only when a run fails with `attempt_count` at or above `MAX_TASK_ATTEMPTS`, which avoids infinite retry loops; a Task also becomes `Failed` when a prerequisite fails terminally (§7). The failure reason is not persisted: the Task keeps `state = 'Failed'` and its `attempt_count`.

**Backoff Resumption:** Because `NOTIFY` only fires on state transition, Workers are not naturally woken when a Task's `next_eligible_at` backoff timer elapses. To ensure precise backoff resumption, a lightweight `BackoffScheduler` goroutine runs in every Worker and executes the following once a second on the Main pool (`backoffResumptionStatement`, `internal/worker/backoff_scheduler.go`). It writes no row and claims nothing; a listening Worker claims each notified Task as usual.

```sql
WITH backoff_ready AS (
    SELECT id FROM tasks
    WHERE state = 'Eligible'
      AND next_eligible_at <= NOW()
      AND next_eligible_at IS NOT NULL
    FOR UPDATE SKIP LOCKED
)
SELECT pg_notify('task_eligible', id::text) FROM backoff_ready;
```

## 7. Strict Failure Cascading Rule (FR-11)

When a prerequisite task hits a terminal `Failed` state, its dependents are evaluated and strictly transitioned to `Failed` as well.

```sql
WITH RECURSIVE cascade_tasks AS (
    SELECT dependent_id AS id FROM task_edges WHERE prereq_id = $1
    UNION
    SELECT e.dependent_id FROM task_edges e
    INNER JOIN cascade_tasks ct ON e.prereq_id = ct.id
)
UPDATE tasks
SET state = 'Failed'
WHERE id IN (SELECT id FROM cascade_tasks) AND state != 'Failed';
```

The Worker runs this statement inside the terminal commit of §6, after the Workflow-row lock, with one difference: its final predicate is `state IN ('Pending', 'Eligible')` instead of `state != 'Failed'` (`failureCascadeStatement`, `internal/worker/dag_evaluator.go`). So a `Claimed` dependent, whose Lease belongs to another Worker, and a `Succeeded` one, which is terminal, are never overwritten, while the traversal still reaches their own dependents. Under the system's own transitions every dependent of a terminally failed Task is `Pending` or already `Failed`, so both predicates write the same rows. The statement changes only `state`, not `updated_at`; `UNION` and the `IN` semi-join write each Task once however many paths reach it.

**Rule:** Failure cascades deterministically to all dependents, short-circuiting downstream execution. Conditional branching based on failure states is explicitly excluded from the MVP.

## 8. Reactive Task Acquisition via LISTEN/NOTIFY (FR-13, NFR-11)

To demonstrate advanced PostgreSQL IPC and eliminate inefficient active polling, Workers acquire tasks reactively:

**NOTIFY on Eligibility Transition:**
Whenever a Task becomes `Eligible` (Workflow submission, DAG evaluation, retry commit or Reaper reclaim) and whenever a retried Task's backoff elapses (BackoffScheduler), the statement that does it issues `pg_notify` on the channel `task_eligible` with the Task id as the payload:
```sql
SELECT pg_notify('task_eligible', id::text);
```

**LISTEN in Worker Daemon:**
Each Worker keeps one PostgreSQL connection of its own for `LISTEN task_eligible`, opened from `DATABASE_URL` and not taken from the Main or Heartbeat pool (`internal/worker/listener.go`). The Go driver (`pgx` v5) offers a blocking `WaitForNotification`, so the listener blocks for notifications without polling. Each notification, and each newly established subscription, wakes the Worker, which then runs the atomic `SKIP LOCKED` claim query (§3). Claim attempts never overlap; a burst of notifications folds into one pending wake.

**Fallback Safety:** A periodic sweep every `LISTEN_FALLBACK_SWEEP_SECONDS` (default 30) starts a claim attempt regardless, as a safety net for `Eligible` Tasks whose notification was missed, for example during a `LISTEN` disconnect. This is a fail-safe, not the primary acquisition path.

## 9. Graceful Shutdown and Heartbeat-Derived Context

**Signal Trapping (NFR-10):**
The `cronos` binary registers `SIGTERM` and `SIGINT` handlers via `signal.NotifyContext` (`cmd/cronos/main.go`). In the Worker role, on signal receipt:
1. The root `context.Context` is cancelled.
2. The Worker stops accepting new Task claims. A *claim gate* closes in the same step in which the main loop observes the stop, before the drain bound starts. A claim attempt reads the gate twice: before its claim transaction begins, and after it begins, immediately before the claim statement; the second read is the single point at which a claim is ordered against the stop. An attempt that finds the gate closed claims nothing, rolls back any begun transaction and is logged with outcome `stopped`. A claim statement sent before the stop was observed completes, and its Task is executed, heartbeated and committed under the drain bound like any other in-flight Task.
3. In-flight Task executions drain up to `SHUTDOWN_TIMEOUT_SECONDS`. The root cancellation does not cancel them: their heartbeat context derives from the claim attempt, not from the root, so renewals keep running during the drain.
4. The process exits with status 0 when it was idle or the drain finished within `SHUTDOWN_TIMEOUT_SECONDS`. When the bound expires, the in-flight execution is cancelled and not committed, its Task stays `Claimed` until its Lease expires and an Active Reaper returns it to `Eligible`, and the process exits with status 1.

The API role gives in-flight requests up to `SHUTDOWN_TIMEOUT_SECONDS` to finish before it exits.

**Exit status:** Both roles exit with status 0 after a clean shutdown and with status 1 on any error (`cmd/cronos/main.go`). A missing or invalid `--role` prints `Error: invalid or missing --role flag. Valid values: api, worker` and the flag usage to stderr before exiting 1; any other startup or run error, such as a failed configuration check (`09_environment_configuration_template.md`), is printed to stderr as `Error: <cause>`.

**Heartbeat-Derived Context:**
Each Task's webhook execution runs under a `context.Context` derived, with `context.WithCancelCause`, from the claim attempt's context (`holdClaimedTask`, `internal/worker/heartbeat.go`). The heartbeat renews the Lease once per `HEARTBEAT_INTERVAL_SECONDS`, starting one interval after the claim, on the Heartbeat pool. The first renewal that matches no row (Lease lost) or fails cancels the context with the cause `errLeaseLost` or `errHeartbeatFailed` and ends the heartbeat without retry, immediately propagating cancellation to the execution. The Worker then skips the commit, so a stale Worker cannot silently continue executing or commit after losing its Lease. When the execution finishes, the heartbeat is stopped and awaited before the commit, so no renewal overlaps or follows it.

## 10. Concurrency Edge Cases

- **Mass Lease Expiry:** If a data center partition drops hundreds of Workers simultaneously, thousands of Tasks expire. The Active Reaper handles this with `LIMIT 1000` in its statement (§4) and another step whenever a step changes exactly 1,000 Tasks. This keeps each transaction small instead of locking a large share of the `tasks` rows at once, so surviving Workers keep claiming.
- **Duplicate Graph Submission:** A Client on an unstable connection might HTTP POST the same Workflow graph twice. The API requires an `Idempotency-Key` UUID, and the Datastore enforces `UNIQUE (idempotency_key)`. The rules for a repeated or concurrent key are in §12.
- **Crash Between Commit-Write and Lease-Release:** Impossible by design. The architecture forces the terminal state write (`state = 'Succeeded'`) and the lease release (`lease_token = NULL`) into a single, atomic SQL `UPDATE` statement. There is zero logical space between the commit and the release for a crash to leave the system in an inconsistent state.
- **LISTEN Connection Drop:** If the `LISTEN` connection drops, the Worker's fallback sweep (every `LISTEN_FALLBACK_SWEEP_SECONDS`) ensures no `Eligible` Tasks are permanently stranded. The listener closes the failed connection, logs one redacted warning and reconnects after a jittered delay that doubles from 1 s to 30 s; each new subscription also wakes the Worker.

## 11. Robust Worker HTTP Client

To maximize fault-recovery signal and resilience when Workers execute outgoing webhooks (NFR-09), the Worker Daemon implements a robust Go HTTP client (`webhookSender` in `internal/worker`) with the following capabilities:
1. **Webhook Description:** A Task's `payload` describes the request as a JSON object whose only members are `url` (required: an absolute `http` or `https` URL with a host and a valid port), `method` (default `POST`), `headers` and `body`, each at most once. `method` MUST be exactly `GET`, `POST`, `PUT`, `PATCH` or `DELETE`, in upper case. `headers` MUST be an object of string values; each name MUST be an RFC 9110 token, unique ignoring case, and not `Host`, `Content-Length`, `Transfer-Encoding` or `Connection`, which `net/http` derives from the request; each value MAY hold only horizontal tab, space and the bytes 0x21–0x7E and 0x80–0xFF, with no space or tab at either end. `body` may be any JSON value, `null` included, and is sent as written. The empty object `{}`, which is also what an omitted payload is stored as, is a no-op that succeeds without sending a request. A payload that breaks these rules is a permanent failure. `Content-Type: application/json` is added when there is a body, and Basic authentication from the URL's user information, each only if the payload sets no such header. The payload, URL, headers and body are never logged.
2. **Context-Aware Timeouts:** Every request is wrapped in the heartbeat-derived `context.Context`, ensuring that if a Lease is lost, the outgoing HTTP request is immediately cancelled. Each try MUST complete within 30 seconds, from dial to the end of the body read.
3. **Jittered Exponential Backoff:** Network failures and HTTP 5xx responses (500 to 599) are retried within one execution before the failure reaches the Datastore-level retry of §6. One execution MUST NOT send more than 4 tries. The nominal waits before retries 1, 2 and 3 are 1 s, 2 s and 4 s, each drawn uniformly from [nominal/2, nominal]. Redirects are not followed: a 3xx is the final answer. Any other non-2xx status, including a 3xx, a 4xx or one above 599, is a permanent failure and is not retried.
4. **Idempotency Header Injection:** A deterministic `Idempotency-Key` header, `<task id>_<attempt_count>`, is set last on every try, so exactly one is sent. All tries of one execution share it, so the receiver can deduplicate them, protecting against double-execution if a GC-paused Worker completes a request after its Lease expires; each claim increments `attempt_count` and so gets a new key.
5. **Result:** A 2xx answer is a success. The stored `result_payload` is a JSON object with `status_code`, `body` (the response body as text) and `body_truncated`, or `{}` for the no-op success; a response body is kept up to 262,144 bytes (256 KiB) and flagged as truncated beyond that. Because JSONB text cannot hold invalid UTF-8 or NUL, each invalid byte and each NUL character in the kept body is replaced by one U+FFFD before it is stored, and valid text is kept as received (`storableBodyText`, `internal/worker/committer.go`).

## 12. API Request Handling and Limits

The generated contract (`api/swagger.json`, `api/swagger.yaml`, described in `06_api_specification.yaml`) states the routes, parameters, request and response schemas, status codes, the `Location` header and the `error_code` values. This section states the request handling it cannot express. Every limit names the layer that enforces it and the response a violation gets.

**Limits:**

- A request body MUST NOT exceed 268,435,456 bytes (256 MiB). Enforced for every route by the API Gateway's body-size middleware (`maxRequestBodyBytes = 256 << 20`, `internal/api/middleware.go`, through `http.MaxBytesReader`): the submission handler answers HTTP 413 with `error_code` `bad-request`, and the server closes the connection after replying.
- A Workflow MUST NOT exceed 10,000 Tasks (`maxNodeCount`, `internal/workflow/validator.go`). Enforced by the API Gateway before any write: HTTP 400, `invalid-graph`.
- A prerequisite chain MUST NOT be longer than 50 Tasks, counted in Tasks rather than edges (`maxDAGDepth`, `internal/workflow/validator.go`). Enforced by the API Gateway before any write: HTTP 400, `invalid-graph`.
- A Task `payload` MUST NOT exceed 262,144 bytes (256 KiB), inclusive, measured on its raw JSON bytes as submitted (`maxPayloadBytes`, `internal/workflow/service.go`). Enforced by the API Gateway before any write: HTTP 400, `bad-request`.
- A Task MUST be storable in its columns (`checkIdentifier`, `checkPayload`, `internal/workflow/storable.go`). Its `id`, stored in `tasks.name`, MUST NOT contain a NUL character or be longer than 255 characters. Its `payload`, stored as JSONB, MUST be valid UTF-8 and valid JSON with no `\u0000` escape, no unpaired UTF-16 surrogate escape and no number outside PostgreSQL's `numeric` range (at most 131,072 digits before the decimal point and 16,383 after it, and an exponent of at most 1,073,741,823 in magnitude). Enforced by the API Gateway before any write: HTTP 400, `bad-request`.
- The request body MUST NOT nest objects and arrays more than 10,000 levels deep, counting the top-level object as level 1 (`maxBodyNestingDepth`, `internal/api/workflow_request.go`). Enforced by the API Gateway while decoding: HTTP 400, `bad-request`.
- Request headers MUST arrive within 5 seconds of the connection being accepted (`readHeaderTimeout`, `internal/api/server.go`); otherwise the server closes the connection.

**Validation order for `POST /api/v1/workflows`** (`readSubmission`, `internal/api/workflow_handler.go`; `Submit`, `internal/workflow/service.go`). The first failure decides the response:

1. The body is read to its end or to the 256 MiB cap before anything else is reported, so an over-cap body always gets 413, even when the header or the JSON is also bad.
2. An unreadable body: 400, `bad-request`.
3. The `Idempotency-Key` header: exactly one value, a UUID in the 36-character hyphenated form, any case and any version; a missing, repeated or non-canonical key: 400, `bad-request`. The key is stored lowercased, so keys differing only in case are the same key.
4. The body is decoded strictly: a top-level object whose only member is `tasks`, an array of Task objects whose only members are `id`, `payload` and `prerequisites`, with no repeated member names. A malformed body: 400, `bad-request`.
5. The key is looked up. If it is already stored, the API answers 200 with the Workflow's current state, and nothing else in the body is checked or written.
6. Three passes, each over every Task, in this order (`validateSubmission`, `internal/workflow/service.go`): first the graph, in the order of §1 (node count, structure, cycle, depth); then each Task's payload size; then each Task's storability, in submission order, its `id` before its `payload`. Because the passes are separate, an oversized payload on a later Task is reported before an unstorable `id` on an earlier one, and a graph failure before either: 400 with `invalid-graph`, `cycle-detected` or `bad-request` as listed above.
7. The Workflow, its Tasks and its edges are inserted, and the Tasks without prerequisites are promoted (§2), in one read-committed transaction: 201 with a `Location` header naming `/api/v1/workflows/{id}`.

**Idempotency-Key replay rules:**

- A repeated key is answered 200 with the stored Workflow's current state, which may have moved on since submission. Because the lookup comes before graph validation (step 5), a repeated key with a different body, even one with a cycle or an oversized payload, is answered 200 with the stored Workflow, as long as the body decodes (step 4).
- Two concurrent first submissions with one key both pass the lookup. The insert uses `ON CONFLICT (idempotency_key) DO NOTHING` (`internal/workflow/store.go`), so exactly one of them stores the Workflow and answers 201; the other writes nothing, reads the winner's committed Workflow in its own transaction, and answers 200.
- A 500 (`internal-error`) means the outcome is unknown: the failure may have followed a successful commit. The Client retries with the same key, which answers 200 if the Workflow was stored and 201 if it was not; a new key could create a duplicate.

**Observing Workflow Status:** the Workflow Status and Task States are observed only by polling `GET /api/v1/workflows/{id}`. The API Gateway registers exactly three routes, `POST /api/v1/workflows`, `GET /api/v1/workflows/{id}` and `GET /api/v1/health` (`cmd/cronos/main.go` through `Server.Handle`, `internal/api/server.go`), and offers no push channel: no streaming, server-sent events or callbacks to Clients.

**Health check:** `GET /api/v1/health` pings the Datastore with a 2-second timeout (`healthPingTimeout`, `internal/api/health_handler.go`). A successful ping is answered 200 with `{"status":"ok"}`; a failed or timed-out ping is logged and answered 503 with `{"status":"unavailable"}`.

**Unmatched routes:** A request whose path matches no route gets 404, and one whose path matches a route but not its method gets 405 with an `Allow` header listing the route's methods (a `GET` route also allows `HEAD`). Both come from Go's `http.ServeMux` with a plain-text body, not the JSON error envelope of the generated contract.

**Request ID:** Every response carries a fresh `X-Request-ID` header (a UUID); an inbound `X-Request-ID` is ignored. The same value is logged as `request_id` and recorded on the request span (`05_system_architecture_design.md` §8).
