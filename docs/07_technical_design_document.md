# Technical Design Document

## 1. Cycle-Detection and Malformed-Graph Rejection (FR-01)

At submission time, the API Gateway must validate that the provided dependency graph is a Directed Acyclic Graph (DAG). 

```go
func ValidateWorkflowGraph(tasks []Task) error {
	if len(tasks) > 10000 {
		return fmt.Errorf("workflow exceeds maximum node count")
	}
	// build adjacency list representation
	graph := make(map[string][]string)
	for _, t := range tasks {
		graph[t.ID] = t.Dependencies
	}
	visited := make(map[string]int) // 0: unvisited, 1: visiting (in stack), 2: fully visited

	var dfs func(nodeID string, depth int) error
	dfs = func(nodeID string, depth int) error {
		if depth > 50 {
			return fmt.Errorf("maximum DAG depth exceeded")
		}
		if visited[nodeID] == 1 {
			return fmt.Errorf("cycle detected involving task: %s", nodeID)
		}
		if visited[nodeID] == 2 {
			return nil
		}

		visited[nodeID] = 1
		for _, prereqID := range graph[nodeID] {
			if err := dfs(prereqID, depth+1); err != nil {
				return err
			}
		}
		visited[nodeID] = 2
		return nil
	}

	for _, t := range tasks {
		if err := dfs(t.ID, 1); err != nil {
			return err
		}
	}
	return nil
}
```

**Correctness Argument:**
This algorithm leverages Depth-First Search (DFS) with a recursion stack tracker (the `visiting` state `1`). In directed graphs, a cycle exists if and only if a DFS traversal encounters a back-edge (a node currently in the active recursion stack). Because the graph size is strictly bounded by a maximum node count (e.g., 10,000) and depth is limited to 50 levels to prevent recursive CTE execution limits, this O(V + E) evaluation executes synchronously and deterministically rejects cycles and oversized graphs before hitting the datastore.

## 2. Eligibility Computation and Incremental Recomputation (FR-02, FR-11)

To avoid scanning the entire graph constantly, Task eligibility is dynamically evaluated using relational graph edges and `NOT EXISTS` lookups. 

```sql
-- Executed as a single transaction when Task A transitions to Succeeded
BEGIN;

-- 1. Mark the current task as succeeded and release its lease
UPDATE tasks 
SET state = 'Succeeded', lease_token = NULL, result_payload = $1
WHERE id = $2 AND lease_token = $3 AND worker_id = $4 AND expires_at > NOW();

-- 2. Transition newly eligible tasks and issue NOTIFY
WITH newly_eligible AS (
    UPDATE tasks t
    SET state = 'Eligible'
    WHERE t.state = 'Pending' 
      AND t.id IN (SELECT dependent_id FROM task_edges WHERE prereq_id = $2)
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
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $2)
  AND NOT EXISTS (
    SELECT 1 FROM tasks WHERE workflow_id = (SELECT workflow_id FROM tasks WHERE id = $2) AND state != 'Succeeded'
  );

COMMIT;
```

**Execution note (S-21).** The Worker runs this block as S-18's success commit followed by three statements, all in one read-committed transaction on the Heartbeat pool: a Workflow lock, `SELECT id FROM workflows WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1) FOR NO KEY UPDATE`; then steps 2 and 3 above. In those three statements the Task id is `$1`, because the result payload is no longer a parameter. The lock is the one addition. Without it, two success commits in the same Workflow can each read the other's Task as unfinished, because their `NOT EXISTS` checks read without locking. Neither would then unlock a shared dependent or complete the Workflow, and nothing would ever revisit them. With it, the evaluations of one Workflow run one at a time, and the later one sees the earlier one's success. Locks are taken in this order: the committed Task's row, then its Workflow row, then the dependents' rows. Any later statement that writes these rows (S-22) must follow the same order. If the success update matches 0 rows (Lease lost), the transaction is rolled back and none of the three statements runs. See `specs/021-dag-evaluator-success/spec.md` FR-001 to FR-010.

**Correctness Argument:**
By translating the DAG edges into a flat relational counter system, the state transitions are computed incrementally. The ACID transaction guarantees that the success of a prerequisite and the unlock of its dependents occur atomically. If the transaction crashes midway, the database rolls back, preventing dangling state inconsistencies.

**Submission-Time Promotion:**
The incremental recomputation above fires only when a prerequisite succeeds, so it can never reach a Task that has no prerequisites. Those Tasks are promoted at submission instead: in the same transaction that inserts the Workflow, its Tasks and its edges, the API Gateway runs one statement that moves every `Pending` Task of the new Workflow with no `task_edges` row as dependent to `Eligible`, and issues one `pg_notify('task_eligible', id::text)` per moved Task. The notifications are delivered only if the submission commits, so a Worker never sees a Task of a Workflow that is not yet durable. Tasks with prerequisites stay `Pending` until the recomputation above unlocks them.

## 3. Atomic Claim Operation (FR-03, FR-13)

Workers pull tasks from the database using PostgreSQL's row-level locking primitives.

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
Expiry is enforced by an **active reaper** (a background goroutine running in the Worker), *not* lazily on read.

```sql
-- Active Reaper (Continuous while-loop draining expired tasks)
-- All workers run this concurrently, relying on SKIP LOCKED to prevent double-reaping.

WITH expired_tasks AS (
    SELECT id FROM tasks 
    WHERE state = 'Claimed' AND expires_at < NOW()
    ORDER BY expires_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1000
)
UPDATE tasks 
SET state = 'Eligible',
    lease_token = NULL,
    worker_id = NULL
WHERE id IN (SELECT id FROM expired_tasks);

SELECT pg_notify('task_eligible', id::text) FROM expired_tasks;
```

**Execution note (S-20):** The Worker runs this query as the single statement pinned in `specs/020-active-reaper/spec.md` (020/FR-002). PostgreSQL makes a `WITH` name visible only within its own statement, so the `pg_notify` statement above cannot read `expired_tasks`. The `UPDATE` therefore becomes a second `WITH` item, `reaped_tasks`, that returns the changed ids, and `pg_notify` reads those. Every predicate, the ordering, the locking clause, the limit and the `SET` list are unchanged, and the notifications are delivered only if the statement commits.

**Justification:** Lazy expiration on read requires the worker's pull query to hunt for `expires_at < NOW()`. However, mixing new tasks with expired tasks complicates the retry/backoff logic (as expired tasks should technically undergo a backoff penalty). By using an active reaper, the system guarantees a distinct state transition from `Claimed` back to `Eligible` or `Failed`, ensuring all telemetry and state-machine rules trigger predictably. 
**Clock-Skew Tolerance:** Both the renewal and the reaper queries rely exclusively on `NOW()`, which is evaluated on the PostgreSQL server. Because workers never assert their local time, distributed clock-drift across worker nodes is rendered irrelevant.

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
This is an optimistic concurrency control mechanism. If a Worker is slow (e.g., GC pause, network partition) and its lease expires, the Active Reaper will change the `lease_token` and the state. When the stale Worker finally issues the commit `UPDATE`, the `WHERE` clause fails on two fronts: `expires_at > NOW()` is false, and `lease_token = :worker_token` is false. The database updates exactly 0 rows. The Worker checks the affected row count, sees 0, and safely discards its local success state, honoring the fact that another Worker has taken ownership.

**Connection Pool Segregation:** To prevent connection pool exhaustion under load from blocking Worker heartbeats and commits (which would lead to false lease expirations), the Worker daemon segregates its database connection pools. A dedicated micro-pool is reserved strictly for heartbeat and commit transactions, completely isolated from the potentially highly-contentious task acquisition pool. The Active Reaper and Backoff Scheduler are explicitly assigned to the primary acquisition pool to ensure the micro-pool remains unblocked.

## 6. Retry, Backoff Policy, and Poison-Task Handling (FR-19, FR-11)

```go
func HandleTaskFailure(taskID string, token string, workerID string, currentAttempt int, err error, errJSON string) {
    if currentAttempt >= MAX_TASK_ATTEMPTS {
        // Poison task: Exhausted retries
        db.Exec(`UPDATE tasks SET state = 'Failed', lease_token = NULL 
                 WHERE id = $1 AND lease_token = $2 AND worker_id = $3 AND expires_at > NOW()`, taskID, token, workerID)

        CascadeFailure(taskID)
        
        // Mark Workflow as Failed
        db.Exec(`UPDATE workflows SET status = 'Failed', updated_at = NOW() 
                 WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)`, taskID)
    } else {
        // Temporary failure: exponential backoff, in one transaction (S-18).
        tx := db.Begin()
        res := tx.Exec(`UPDATE tasks
                 SET state = 'Eligible',
                     lease_token = NULL,
                     worker_id = NULL,
                     next_eligible_at = NOW() + ($4 * INTERVAL '1 minute')
                 WHERE id = $1 AND lease_token = $2 AND worker_id = $3 AND expires_at > NOW()`,
                 taskID, token, workerID, int64(1)<<currentAttempt)
        if res.RowsAffected() != 1 {
            tx.Rollback() // 0 rows: Lease lost, rejected, no notification; any other count: failed
            return
        }
        tx.Exec(`SELECT pg_notify('task_eligible', $1)`, taskID)
        tx.Commit() // the notification is delivered only if this commit succeeds
    }
}
```

**Commit scope (S-18):** The `CascadeFailure` call and the Workflow-failure `UPDATE` in the poison branch belong to S-22 (failure cascading), not to the commit, which writes only the poison-Task `UPDATE`. Since S-22, the terminal commit runs as one transaction holding the poison-Task `UPDATE`, the Workflow lock, the cascade and the Workflow-failure `UPDATE`; see the §7 execution note.

**Distinction:** A task that has never been attempted will sit in `Pending` or `Eligible` with `attempt_count = 0`. Repeated failures increment the `attempt_count`. A poison task is cleanly identified as reaching the terminal `Failed` state exclusively via `attempt_count >= MAX_TASK_ATTEMPTS`, avoiding infinite retry loops while preserving the task's exact failure telemetry.

**Backoff Resumption:** Because `NOTIFY` only fires on state transition, workers are not naturally woken when a task's `next_eligible_at` backoff timer elapses. To ensure precise backoff resumption, a lightweight `BackoffScheduler` goroutine runs in the Worker, executing the following every 1 second:

```sql
WITH backoff_ready AS (
    SELECT id FROM tasks 
    WHERE state = 'Eligible' 
      AND next_eligible_at <= NOW()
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

**Execution note (S-22).** The Worker runs this statement inside S-18's terminal commit, in one read-committed transaction on the Heartbeat pool: the poison-Task `UPDATE` (§6); then, if it matched exactly one row, the Workflow lock from §2's S-21 note; then this statement; then §6's Workflow-failure `UPDATE`. Locks are taken in §2's order: the committed Task's row, then its Workflow row, then the dependents' rows. The state predicate is narrowed from `state != 'Failed'` to `state IN ('Pending', 'Eligible')`, so a `Claimed` dependent (whose Lease belongs to another Worker) or a `Succeeded` one (terminal) is never overwritten; the traversal is unchanged, so their own dependents are still reached. Under the system's own transitions every dependent of a terminally failed Task is `Pending` or already `Failed`, so both predicates write the same rows. If the poison-Task `UPDATE` matches 0 rows (Lease lost), the transaction is rolled back and nothing cascades. See `specs/022-dag-failure-cascade/spec.md` FR-001 to FR-010.

**Rule:** Failure cascades deterministically to all dependents, short-circuiting downstream execution. Conditional branching based on failure states is explicitly excluded from the MVP.

## 8. Reactive Task Acquisition via LISTEN/NOTIFY (FR-13)

To demonstrate advanced PostgreSQL IPC and eliminate inefficient active polling, Workers acquire tasks reactively:

**NOTIFY on Eligibility Transition:**
Whenever a Task transitions to `Eligible` (via Workflow submission, DAG evaluation or reaper reclaim), the transaction issues:
```sql
SELECT pg_notify('task_eligible', id::text);
```

**LISTEN in Worker Daemon:**
Each Worker maintains a dedicated PostgreSQL connection with `LISTEN task_eligible`. The Go driver (`pgx`) exposes a non-blocking notification channel. When a notification arrives, the Worker wakes and executes the atomic `SKIP LOCKED` claim query.

**Fallback Safety:** A periodic low-frequency sweep (every 30s) acts as a safety net to claim any `Eligible` tasks that may have been missed due to transient `LISTEN` disconnects. This is a fail-safe, not the primary acquisition path.

## 9. Graceful Shutdown and Heartbeat-Derived Context

**Signal Trapping (NFR-10):**
The Worker binary registers `SIGTERM` and `SIGINT` handlers via `signal.NotifyContext`. On signal receipt:
1. The root `context.Context` is cancelled.
2. The Worker stops accepting new Task claims.
3. In-flight Task executions drain up to `SHUTDOWN_TIMEOUT_SECONDS`.
4. The process exits cleanly.

**S-23 execution note:** Step 2 is implemented as a *claim gate*. The Worker closes it in the same step in which its main loop observes the stop, before the drain bound starts. A claim attempt reads the gate twice: before its claim transaction begins (Read A), and after it begins, immediately before the claim statement (Read B). Read B is the single point at which a claim is ordered against the stop. An attempt that finds the gate closed claims nothing, rolls back any begun transaction and is logged with outcome `stopped`. A claim statement sent before the stop is observed (Read B found the gate open) completes, and its Task is executed, heartbeated and committed under the drain bound like any other in-flight Task. The process exits 0 when it was idle or the drain finished within `SHUTDOWN_TIMEOUT_SECONDS`. It exits non-zero when the bound expired: the in-flight execution is then cancelled and not committed, and its Task stays `Claimed` until its Lease expires and an Active Reaper returns it to `Eligible`.

**Heartbeat-Derived Context:**
Each Task payload execution receives a `context.Context` derived from the heartbeat loop. If a heartbeat fails (e.g., network partition, lease lost to reaper), the heartbeat goroutine calls `cancel()`, immediately propagating cancellation to the payload execution. This ensures a stale Worker cannot silently continue executing after losing its Lease.

```go
// Pseudocode: Heartbeat-derived context binding
func (w *Worker) executeTask(parentCtx context.Context, task Task) {
    heartbeatCtx, heartbeatCancel := context.WithCancel(parentCtx)
    defer heartbeatCancel()

    go func() {
        ticker := time.NewTicker(heartbeatInterval)
        defer ticker.Stop()
        for {
            select {
            case <-heartbeatCtx.Done():
                return
            case <-ticker.C:
                if err := w.renewLease(heartbeatCtx, task.ID, task.LeaseToken); err != nil {
                    heartbeatCancel() // Lease lost; cancel payload
                    return
                }
            }
        }
    }()

    w.executePayload(heartbeatCtx, task) // Payload respects cancellation
}
```

## 10. Concurrency Edge Cases

*   **Mass Lease Expiry:** If a data center partition drops hundreds of workers simultaneously, thousands of tasks expire. The Active Reaper handles this by appending `LIMIT 1000` to its update query and looping. This prevents large transaction blocks from locking the entire `tasks` table and choking out surviving workers.
*   **Duplicate Graph Submission:** A client on an unstable connection might HTTP POST the same workflow graph twice. The API specification requires an `Idempotency-Key` UUID. The database enforces a `UNIQUE(idempotency_key)` constraint. The second concurrent transaction yields a constraint violation, which the API cleanly intercepts, queries the existing workflow, and returns an HTTP 200 OK with the existing representation without side-effects.
*   **Crash Between Commit-Write and Lease-Release:** Impossible by design. The architecture forces the terminal state write (`state = 'Succeeded'`) and the lease release (`lease_token = NULL`) into a single, atomic SQL `UPDATE` statement. There is zero logical space between the commit and the release for a crash to leave the system in an inconsistent state.
*   **LISTEN Connection Drop:** If the `LISTEN` connection drops, the Worker's fallback periodic sweep (every 30s) ensures no `Eligible` tasks are permanently stranded. The Worker re-establishes the `LISTEN` connection on the next iteration.

## 11. Robust Worker HTTP Client

To maximize fault-recovery signal and resilience when Workers execute outgoing webhooks or HTTP requests (NFR-09), the Worker Daemon implements a robust Go HTTP client wrapped with the following capabilities:
1. **Context-Aware Timeouts:** Every request is wrapped in the heartbeat-derived `context.Context`, ensuring that if a Lease is lost, the outgoing HTTP request is immediately cancelled.
2. **Jittered Exponential Backoff:** Network failures or HTTP 5xx responses trigger immediate localized retries with jittered exponential backoff before bubbling the error up to the Database-level retry mechanism.
3. **Idempotency Header Injection:** A deterministic `Idempotency-Key` header (combining `task_id` and `attempt_count`) is automatically injected into all outgoing webhooks to force downstream receiver deduplication, protecting against double-execution if a GC-paused Worker completes a request after its lease expires.

**Limits (S-17).** One execution sends at most 4 tries. The nominal waits before the retries are 1 s, 2 s and 4 s, each drawn uniformly from [nominal/2, nominal]. Each try has a 30 s timeout. Response bodies are kept up to 262,144 bytes and flagged when truncated. Redirects are not followed, and 3xx, 4xx and out-of-range statuses are not retried.
