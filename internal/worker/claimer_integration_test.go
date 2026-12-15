//go:build integration

package worker

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"cronos/internal/config"
	"cronos/internal/db"
	"cronos/internal/uuid"
)

// ---------------------------------------------------------------------------
// Claim integration harness (015 research R-08): one database per test from the S-13 helper, with
// the schema migration applied. Seeding uses the Datastore clock only.
// TC-92: the claim against a real Datastore. TC-93: the running Worker claims on wake and sweep.
// ---------------------------------------------------------------------------

// claimBound is SC-005's bound: an Eligible Task is Claimed within 2 s of its committed
// notification.
const claimBound = 2 * time.Second

// newClaimTestDatabase creates a per-test database (skipping when DATABASE_URL is unset), opens a
// pool on it and applies the schema migration.
func newClaimTestDatabase(t *testing.T) (listenerTestURLs, *sql.DB) {
	t.Helper()
	urls := newListenerTestDatabase(t)
	sqlDB, err := sql.Open("pgx", urls.pool)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := sqlDB.Close(); closeErr != nil {
			t.Errorf("close test pool: %v", closeErr)
		}
	})
	schema, err := os.ReadFile("../../migrations/001_initial_schema_up.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	if _, err := sqlDB.ExecContext(t.Context(), string(schema)); err != nil {
		t.Fatalf("apply migration: %v", err)
	}
	return urls, sqlDB
}

// seedWorkflow inserts one Workflow and returns its id.
func seedWorkflow(ctx context.Context, t *testing.T, sqlDB *sql.DB) string {
	t.Helper()
	var id string
	if err := sqlDB.QueryRowContext(ctx,
		"INSERT INTO workflows (idempotency_key) VALUES ($1) RETURNING id::text", uuid.NewV4()).Scan(&id); err != nil {
		t.Fatalf("seed workflow: %v", err)
	}
	return id
}

// taskSeed describes one Task to insert. A nil nextEligibleOffset stores NULL.
type taskSeed struct {
	state              string
	payload            string
	attemptCount       int
	createdAgo         time.Duration
	nextEligibleOffset *time.Duration
}

func offset(d time.Duration) *time.Duration { return &d }

// intervalParam renders d as a PostgreSQL interval literal, bound as a parameter.
func intervalParam(d time.Duration) string { return fmt.Sprintf("%d microseconds", d.Microseconds()) }

// seedTask inserts one Task with server-side times and returns its id.
func seedTask(ctx context.Context, t *testing.T, sqlDB *sql.DB, workflowID string, s taskSeed) string {
	t.Helper()
	payload := s.payload
	if payload == "" {
		payload = "{}"
	}
	var next any
	if s.nextEligibleOffset != nil {
		next = intervalParam(*s.nextEligibleOffset)
	}
	var id string
	err := sqlDB.QueryRowContext(ctx, `
		INSERT INTO tasks (workflow_id, name, state, payload, attempt_count, created_at, next_eligible_at)
		VALUES ($1, 'task', $2, $3::jsonb, $4, NOW() - $5::interval,
		        CASE WHEN $6::interval IS NULL THEN NULL ELSE NOW() + $6::interval END)
		RETURNING id::text`,
		workflowID, s.state, payload, s.attemptCount, intervalParam(s.createdAgo), next).Scan(&id)
	if err != nil {
		t.Fatalf("seed task: %v", err)
	}
	return id
}

func eligibleSeed(createdAgo time.Duration) taskSeed {
	return taskSeed{state: "Eligible", createdAgo: createdAgo}
}

// taskRow is every column of one Task, as text, so rows compare with ==.
type taskRow struct {
	id, workflowID, name, state, payload         string
	resultPayload, workerID, leaseToken, expires sql.NullString
	nextEligibleAt                               sql.NullString
	attemptCount                                 int
	createdAt, updatedAt                         string
}

func readTask(ctx context.Context, t *testing.T, sqlDB *sql.DB, id string) taskRow {
	t.Helper()
	var r taskRow
	err := sqlDB.QueryRowContext(ctx, `
		SELECT id::text, workflow_id::text, name, state, payload::text, result_payload::text, worker_id,
		       lease_token::text, expires_at::text, attempt_count, next_eligible_at::text,
		       created_at::text, updated_at::text
		FROM tasks WHERE id = $1`, id).Scan(
		&r.id, &r.workflowID, &r.name, &r.state, &r.payload, &r.resultPayload, &r.workerID,
		&r.leaseToken, &r.expires, &r.attemptCount, &r.nextEligibleAt, &r.createdAt, &r.updatedAt)
	if err != nil {
		t.Fatalf("read task %s: %v", id, err)
	}
	return r
}

func deleteAllTasks(ctx context.Context, t *testing.T, sqlDB *sql.DB) {
	t.Helper()
	if _, err := sqlDB.ExecContext(ctx, "DELETE FROM tasks"); err != nil {
		t.Fatalf("delete tasks: %v", err)
	}
}

func testIdentity() string {
	return newWorkerIdentity(func() (string, error) {
		h, err := os.Hostname()
		if err != nil {
			return "", fmt.Errorf("hostname: %w", err)
		}
		return "it-" + h, nil
	})
}

func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		t.Fatalf("unmarshal %q: %v", a, err)
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		t.Fatalf("unmarshal %q: %v", b, err)
	}
	ja, err := json.Marshal(va)
	if err != nil {
		t.Fatalf("marshal %v: %v", va, err)
	}
	jb, err := json.Marshal(vb)
	if err != nil {
		t.Fatalf("marshal %v: %v", vb, err)
	}
	return bytes.Equal(ja, jb)
}

// ---------------------------------------------------------------------------
// TC-92
// ---------------------------------------------------------------------------

func TestClaimIntegration_SelectionRules(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	future := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Eligible", createdAgo: 10 * time.Minute, nextEligibleOffset: offset(time.Hour)})
	nullDelay := seedTask(ctx, t, sqlDB, wf, eligibleSeed(9*time.Minute))
	elapsed := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Eligible", createdAgo: 8 * time.Minute, nextEligibleOffset: offset(-time.Second)})
	untouched := make([]string, 0, 5)
	untouched = append(untouched, future)
	for _, state := range []string{"Pending", "Claimed", "Succeeded", "Failed"} {
		untouched = append(untouched, seedTask(ctx, t, sqlDB, wf, taskSeed{state: state, createdAgo: 20 * time.Minute}))
	}
	snapshots := map[string]taskRow{}
	for _, id := range untouched {
		snapshots[id] = readTask(ctx, t, sqlDB, id)
	}

	identity := testIdentity()
	claimedIDs := map[string]bool{}
	for range 10 {
		task, claimed, err := claimTask(ctx, sqlDB, identity, 30)
		if err != nil {
			t.Fatalf("claimTask() error = %v", err)
		}
		if !claimed {
			break
		}
		claimedIDs[task.id] = true
	}
	if len(claimedIDs) != 2 || !claimedIDs[nullDelay] || !claimedIDs[elapsed] {
		t.Errorf("claimed %v, want exactly the NULL-delay %s and elapsed-delay %s Tasks", claimedIDs, nullDelay, elapsed)
	}
	for id, before := range snapshots {
		if after := readTask(ctx, t, sqlDB, id); after != before {
			t.Errorf("ineligible Task changed:\nbefore %+v\nafter  %+v", before, after)
		}
	}
}

func TestClaimIntegration_OldestFirst(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	seedTask(ctx, t, sqlDB, wf, eligibleSeed(2*time.Minute))
	oldest := seedTask(ctx, t, sqlDB, wf, eligibleSeed(3*time.Minute))
	seedTask(ctx, t, sqlDB, wf, eligibleSeed(time.Minute))
	task, claimed, err := claimTask(ctx, sqlDB, testIdentity(), 30)
	if err != nil || !claimed {
		t.Fatalf("claimTask() = (_, %v, %v), want claimed", claimed, err)
	}
	if task.id != oldest {
		t.Errorf("claimed %s, want the oldest Task %s", task.id, oldest)
	}
}

func TestClaimIntegration_ClaimedRowAndResult(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	const payload = `{"job": "resize", "sizes": [64, 128], "nested": {"ok": true}}`
	id := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Eligible", payload: payload, attemptCount: 2, createdAgo: time.Minute})
	before := readTask(ctx, t, sqlDB, id)
	identity := testIdentity()

	task, claimed, err := claimTask(ctx, sqlDB, identity, 30)
	if err != nil || !claimed {
		t.Fatalf("claimTask() = (_, %v, %v), want claimed", claimed, err)
	}
	var remaining float64
	if err := sqlDB.QueryRowContext(ctx, "SELECT EXTRACT(EPOCH FROM expires_at - NOW())::float8 FROM tasks WHERE id = $1", id).Scan(&remaining); err != nil {
		t.Fatalf("read expiry: %v", err)
	}
	after := readTask(ctx, t, sqlDB, id)

	if task.id != id || !v4UUIDPattern.MatchString(task.leaseToken) || !jsonEqual(t, task.payload, []byte(before.payload)) {
		t.Errorf("returned task {%s %s %s}, want id %s, a v4 token and the stored payload", task.id, task.payload, task.leaseToken, id)
	}
	if after.state != "Claimed" || after.workerID.String != identity || after.leaseToken.String != task.leaseToken || after.attemptCount != 3 {
		t.Errorf("row after claim = %+v, want Claimed by %q with the returned token and attempt_count 3", after, identity)
	}
	if task.attemptCount != 3 || task.workflowID != wf {
		t.Errorf("returned attempt count and Workflow = {%d %s}, want {3 %s}", task.attemptCount, task.workflowID, wf)
	}
	if remaining <= 29 || remaining > 30 {
		t.Errorf("expires_at - NOW() = %.3f s, want within (29, 30]", remaining)
	}
	unchanged := before
	unchanged.state, unchanged.workerID, unchanged.leaseToken = after.state, after.workerID, after.leaseToken
	unchanged.expires, unchanged.attemptCount = after.expires, after.attemptCount
	if after != unchanged {
		t.Errorf("columns outside the Lease changed:\nbefore %+v\nafter  %+v", before, after)
	}

	t.Run("large payload", func(t *testing.T) { assertLargePayloadClaim(t, sqlDB, wf, identity) })
}

// assertLargePayloadClaim claims a Task whose payload is 262,000 bytes and checks it is returned
// whole and JSON-equal to the stored value.
func assertLargePayloadClaim(t *testing.T, sqlDB *sql.DB, wf, identity string) {
	t.Helper()
	ctx := t.Context()
	deleteAllTasks(ctx, t, sqlDB)
	const target = 262_000
	blob := strings.Repeat("a", target-len(`{"blob":""}`))
	large := `{"blob":"` + blob + `"}`
	if len(large) != target {
		t.Fatalf("payload is %d bytes, want %d", len(large), target)
	}
	largeID := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Eligible", payload: large})
	task, claimed, err := claimTask(ctx, sqlDB, identity, 30)
	if err != nil || !claimed || task.id != largeID {
		t.Fatalf("claimTask() = (%s, %v, %v), want claimed %s", task.id, claimed, err, largeID)
	}
	var stored []byte
	var storedLen int
	if err := sqlDB.QueryRowContext(ctx, "SELECT payload::text, octet_length(payload::text) FROM tasks WHERE id = $1", largeID).
		Scan(&stored, &storedLen); err != nil {
		t.Fatalf("read payload: %v", err)
	}
	if !jsonEqual(t, task.payload, stored) || len(task.payload) != storedLen {
		t.Errorf("returned payload %d bytes, stored %d bytes; want JSON-equal and the same length", len(task.payload), storedLen)
	}
}

func TestClaimIntegration_NoTaskAvailable(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	identity := testIdentity()
	assertNone := func(t *testing.T) {
		t.Helper()
		task, claimed, err := claimTask(ctx, sqlDB, identity, 30)
		if err != nil || claimed || task.id != "" || task.payload != nil || task.leaseToken != "" {
			t.Fatalf("claimTask() = (%+v, %v, %v), want (zero, false, nil)", task, claimed, err)
		}
	}
	t.Run("empty table", assertNone)

	t.Run("only ineligible Tasks", func(t *testing.T) {
		wf := seedWorkflow(ctx, t, sqlDB)
		ids := make([]string, 0, 5)
		ids = append(ids, seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Eligible", nextEligibleOffset: offset(time.Hour)}))
		for _, state := range []string{"Pending", "Claimed", "Succeeded", "Failed"} {
			ids = append(ids, seedTask(ctx, t, sqlDB, wf, taskSeed{state: state}))
		}
		snapshots := map[string]taskRow{}
		for _, id := range ids {
			snapshots[id] = readTask(ctx, t, sqlDB, id)
		}
		assertNone(t)
		for id, before := range snapshots {
			if after := readTask(ctx, t, sqlDB, id); after != before {
				t.Errorf("Task changed:\nbefore %+v\nafter  %+v", before, after)
			}
		}
	})
}

func TestClaimIntegration_CancelledBeforeCommit(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	id := seedTask(ctx, t, sqlDB, wf, eligibleSeed(time.Minute))
	before := readTask(ctx, t, sqlDB, id)

	blocker, err := pgx.Connect(ctx, urls.notify)
	if err != nil {
		t.Fatalf("blocker connection: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := blocker.Close(context.Background()); closeErr != nil {
			t.Errorf("close blocker connection: %v", closeErr)
		}
	})
	blockTx, err := blocker.Begin(ctx)
	if err != nil {
		t.Fatalf("blocker BEGIN: %v", err)
	}
	if _, lockErr := blockTx.Exec(ctx, "LOCK TABLE tasks IN ACCESS EXCLUSIVE MODE"); lockErr != nil {
		t.Fatalf("LOCK TABLE: %v", lockErr)
	}

	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("pin claim connection: %v", err)
	}
	t.Cleanup(func() {
		// database/sql closes the session itself when the claim is cancelled mid-statement, so
		// sql.ErrConnDone is expected here.
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, sql.ErrConnDone) {
			t.Errorf("close claim connection: %v", closeErr)
		}
	})
	claimCtx, cancelClaim := context.WithCancel(ctx)
	t.Cleanup(cancelClaim)
	type result struct {
		claimed bool
		err     error
	}
	done := make(chan result, 1)
	go func() {
		_, claimed, err := claimTask(claimCtx, conn, testIdentity(), 30)
		done <- result{claimed, err}
	}()

	poolApp := strings.TrimSuffix(urls.listenerApp, "_listen") + "_pool"
	pollUntil(t, "claim session waiting on the table lock", func(ctx context.Context) bool {
		var n int
		err := sqlDB.QueryRowContext(ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE application_name = $1 AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`, poolApp).Scan(&n)
		return err == nil && n == 1
	})
	cancelClaim()
	got := <-done
	if got.claimed || !errors.Is(got.err, context.Canceled) {
		t.Fatalf("claimTask() = (_, %v, %v), want failure matching context.Canceled", got.claimed, got.err)
	}
	if err := blockTx.Rollback(ctx); err != nil {
		t.Fatalf("blocker ROLLBACK: %v", err)
	}
	if after := readTask(ctx, t, sqlDB, id); after != before {
		t.Errorf("Task changed by a cancelled claim:\nbefore %+v\nafter  %+v", before, after)
	}
}

// ---------------------------------------------------------------------------
// TC-93
// ---------------------------------------------------------------------------

// claimDaemonIntegration is a production Daemon (New, production handlers, real listener) in its
// own migrated database, with a fake sweep ticker and drain timer and the recording logger.
type claimDaemonIntegration struct {
	d      *Daemon
	logs   *logStore
	ticker *fakeTicker
	urls   listenerTestURLs
	sqlDB  *sql.DB
}

func newClaimDaemonIntegration(t *testing.T) *claimDaemonIntegration {
	t.Helper()
	urls, sqlDB := newClaimTestDatabase(t)
	return newClaimDaemonOn(t, urls, sqlDB)
}

// newClaimDaemonOn is newClaimDaemonIntegration on an existing migrated database, so several
// Daemons can share one.
func newClaimDaemonOn(t *testing.T, urls listenerTestURLs, sqlDB *sql.DB) *claimDaemonIntegration {
	t.Helper()
	pools, err := db.Open(t.Context(), &config.Config{DatabaseURL: urls.pool, DBMaxOpenConns: 2})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if cerr := pools.Close(); cerr != nil {
			t.Errorf("close pools: %v", cerr)
		}
	})
	logger, logs := newRecordingLogger()
	f := &claimDaemonIntegration{d: New(), logs: logs, ticker: newFakeTicker(), urls: urls, sqlDB: sqlDB}
	f.d.newSweepTicker = f.ticker.factory()
	f.d.newDrainTimer = newFakeDrainTimer().factory()
	cfg := validConfig()
	cfg.DatabaseURL = urls.listen
	cfg.LeaseTTLSeconds = 30
	if err := f.d.Init(cfg, pools, logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return f
}

// start runs the Daemon until the test ends or stop is called; stop requires Run to return nil.
func (f *claimDaemonIntegration) start(t *testing.T) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { result <- f.d.Run(ctx) }()
	var stopped bool
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		if err := <-result; err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
	}
	t.Cleanup(stop)
	<-f.ticker.created
	return stop
}

// awaitClaimedEntry waits, bounded, for a claim-attempt entry with outcome claimed.
func (f *claimDaemonIntegration) awaitClaimedEntry(t *testing.T) {
	t.Helper()
	waitWithin(t, f.logs.changed, readinessBound, "claimed claim-attempt entry", func() bool {
		for _, e := range f.logs.snapshot() {
			if e.msg == msgClaimAttempt && e.attrs["outcome"] == any(string(claimOutcomeClaimed)) {
				return true
			}
		}
		return false
	})
}

// installTokenCapture creates, in this test's database only, a trigger that copies every Lease
// token written to tasks into captured_lease_tokens, so the claim's token can be checked without
// racing the commit that clears it. The SQL is fixed; nothing is interpolated.
func installTokenCapture(ctx context.Context, t *testing.T, sqlDB *sql.DB) {
	t.Helper()
	for _, stmt := range []string{
		`CREATE TABLE captured_lease_tokens (task_id uuid NOT NULL, token text NOT NULL)`,
		`CREATE FUNCTION capture_lease_token() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.lease_token IS NOT NULL THEN INSERT INTO captured_lease_tokens VALUES (NEW.id, NEW.lease_token::text); END IF; RETURN NEW; END $$`,
		`CREATE TRIGGER capture_lease_token AFTER INSERT OR UPDATE OF lease_token ON tasks FOR EACH ROW EXECUTE FUNCTION capture_lease_token()`,
	} {
		if _, err := sqlDB.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("install token capture: %v", err)
		}
	}
}

// capturedToken returns the one Lease token captured for id.
func capturedToken(ctx context.Context, t *testing.T, sqlDB *sql.DB, id string) string {
	t.Helper()
	rows, err := sqlDB.QueryContext(ctx, "SELECT token FROM captured_lease_tokens WHERE task_id = $1", id)
	if err != nil {
		t.Fatalf("read captured tokens: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var tokens []string
	for rows.Next() {
		var token string
		if err := rows.Scan(&token); err != nil {
			t.Fatalf("scan captured token: %v", err)
		}
		tokens = append(tokens, token)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read captured tokens: %v", err)
	}
	if len(tokens) != 1 || tokens[0] == "" {
		t.Fatalf("captured %d Lease tokens for the Task, want exactly one non-empty", len(tokens))
	}
	return tokens[0]
}

// awaitCommittedRetry waits, bounded by claimBound, for the commit entry of id with outcome
// committed and state Eligible (the payload is not a webhook, so the execution is a Permanent
// Failure at attempt 1), requires a claimed claim-attempt entry for id from source before it, and
// requires the row the committed retry leaves.
func (f *claimDaemonIntegration) awaitCommittedRetry(t *testing.T, id string, source triggerSource) {
	t.Helper()
	isCommit := func(e recordedEntry) bool {
		return e.msg == msgTaskCommit && e.attrs["task_id"] == any(id) &&
			e.attrs["outcome"] == any(string(commitCommitted)) && e.attrs["state"] == any("Eligible")
	}
	waitWithin(t, f.logs.changed, claimBound, "committed retry of Task "+id, func() bool {
		return slices.ContainsFunc(f.logs.snapshot(), isCommit)
	})
	entries := f.logs.snapshot()
	commitAt := slices.IndexFunc(entries, isCommit)
	claimAt := slices.IndexFunc(entries, func(e recordedEntry) bool {
		return e.msg == msgClaimAttempt && e.attrs["outcome"] == any(string(claimOutcomeClaimed)) &&
			e.attrs["task_id"] == any(id) && e.attrs["source"] == any(string(source))
	})
	if claimAt < 0 || claimAt > commitAt {
		t.Fatalf("no %s claim-attempt entry for Task %s before its commit entry", source, id)
	}
	row := readTask(t.Context(), t, f.sqlDB, id)
	if row.state != "Eligible" || row.attemptCount != 1 || row.leaseToken.Valid || row.workerID.Valid ||
		!row.nextEligibleAt.Valid {
		t.Fatalf("row %+v, want Eligible at attempt 1 with NULL lease_token and worker_id and next_eligible_at set", row)
	}
}

// assertNoSecretLogged checks that no entry contains the seeded payload marker or the Lease token.
func (f *claimDaemonIntegration) assertNoSecretLogged(t *testing.T, token, payloadMarker string) {
	t.Helper()
	for _, e := range f.logs.snapshot() {
		texts := make([]string, 0, 1+len(e.attrs))
		texts = append(texts, e.msg)
		for _, v := range e.attrs {
			texts = append(texts, fmt.Sprint(v))
		}
		for _, text := range texts {
			if strings.Contains(text, payloadMarker) || strings.Contains(text, token) {
				t.Errorf("entry %q leaks the payload or the Lease token: %q", e.msg, text)
			}
		}
	}
}

const daemonPayloadMarker = "d4em0n-pAyL0aD"

func TestClaimIntegration_DaemonClaimsOnNotification(t *testing.T) {
	f := newClaimDaemonIntegration(t)
	installTokenCapture(t.Context(), t, f.sqlDB)
	stop := f.start(t)
	f.logs.waitForMessageCountWithin(t, msgEstablished, 1, readinessBound)
	f.logs.waitForMessageCountWithin(t, msgClaimAttempt, 1, readinessBound)

	notifier, err := pgx.Connect(t.Context(), f.urls.notify)
	if err != nil {
		t.Fatalf("notifier connection: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := notifier.Close(context.Background()); closeErr != nil {
			t.Errorf("close notifier connection: %v", closeErr)
		}
	})
	tx, err := notifier.Begin(t.Context())
	if err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	var wf, id string
	if err := tx.QueryRow(t.Context(), "INSERT INTO workflows (idempotency_key) VALUES ($1) RETURNING id::text", uuid.NewV4()).Scan(&wf); err != nil {
		t.Fatalf("insert workflow: %v", err)
	}
	if err := tx.QueryRow(t.Context(),
		"INSERT INTO tasks (workflow_id, name, state, payload) VALUES ($1, 'task', 'Eligible', $2::jsonb) RETURNING id::text",
		wf, `{"marker":"`+daemonPayloadMarker+`"}`).Scan(&id); err != nil {
		t.Fatalf("insert task: %v", err)
	}
	if _, err := tx.Exec(t.Context(), "SELECT pg_notify('task_eligible', $1)", id); err != nil {
		t.Fatalf("pg_notify: %v", err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	f.awaitCommittedRetry(t, id, triggerWake)
	f.awaitClaimedEntry(t)
	f.assertNoSecretLogged(t, capturedToken(t.Context(), t, f.sqlDB, id), daemonPayloadMarker)
	stop()
}

func TestClaimIntegration_DaemonClaimsOnSweepWithoutListener(t *testing.T) {
	f := newClaimDaemonIntegration(t)
	f.d.wake = make(chan struct{}) // S-13 off switch: open, never delivers, no listener.
	wf := seedWorkflow(t.Context(), t, f.sqlDB)
	id := seedTask(t.Context(), t, f.sqlDB, wf, taskSeed{state: "Eligible", payload: `{"marker":"` + daemonPayloadMarker + `"}`})
	installTokenCapture(t.Context(), t, f.sqlDB)
	stop := f.start(t)
	f.ticker.fire()
	f.logs.waitForMessageCountWithin(t, msgClaimAttempt, 1, readinessBound)
	f.awaitCommittedRetry(t, id, triggerSweep)
	f.awaitClaimedEntry(t)
	f.assertNoSecretLogged(t, capturedToken(t.Context(), t, f.sqlDB, id), daemonPayloadMarker)
	stop()
	if n := f.logs.countMessage(msgEstablished); n != 0 {
		t.Errorf("%q logged %d times with the listener disabled, want 0", msgEstablished, n)
	}
}
