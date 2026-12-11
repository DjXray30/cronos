package worker

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"cronos/internal/db"
	"cronos/internal/uuid"
)

// claimStatement is the Atomic Claim from TDD §3, verbatim except for whitespace and the
// BEGIN/COMMIT, which claimTask issues through database/sql. FOR UPDATE SKIP LOCKED lets
// concurrent Workers each take a different Task without waiting on one another.
// $1 = Worker identity, $2 = Lease token, $3 = Lease TTL in seconds.
const claimStatement = `WITH selected_task AS (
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
RETURNING id, payload, lease_token, attempt_count, workflow_id`

// maxWorkerIdentityLength is the tasks.worker_id VARCHAR(255) limit. PostgreSQL counts it in
// characters, not bytes, so identities are measured in runes.
const maxWorkerIdentityLength = 255

// emptyWorkerIdentityProblem is the text workerIdentityProblem returns for an empty or
// all-whitespace identity.
const emptyWorkerIdentityProblem = "Worker identity is empty"

// workerIdentityProblem returns "" if identity can be stored in tasks.worker_id, or else why not:
// it is blank, or longer than maxWorkerIdentityLength runes. Claim, renewal and commit validation
// all use it so they report the same text.
func workerIdentityProblem(identity string) string {
	if strings.TrimSpace(identity) == "" {
		return emptyWorkerIdentityProblem
	}
	if n := utf8.RuneCountInString(identity); n > maxWorkerIdentityLength {
		return fmt.Sprintf("Worker identity exceeds %d characters (got %d)", maxWorkerIdentityLength, n)
	}
	return ""
}

// errInvalidClaimInput is wrapped by every claimTask argument error. Those are returned before any
// Datastore call; match them with errors.Is.
var errInvalidClaimInput = errors.New("worker: invalid claim input")

// claimDatastore is the one Main pool method a claim uses. *sql.DB satisfies it in production;
// concurrency tests pass a *sql.Conn to give each claimer its own session.
type claimDatastore interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// claimedTask is a Task this Worker has just claimed and now holds a Lease on. attemptCount already
// includes this claim's increment, so it is at least 1. payload (which may carry webhook
// credentials) and leaseToken are secret: never log them or put them in an error. The other fields
// may be logged.
type claimedTask struct {
	id           string
	payload      json.RawMessage
	leaseToken   string
	attemptCount int
	workflowID   string
}

// claimTask makes one claim attempt in its own transaction on ds, holding only claimStatement. It
// returns (task, true, nil) on a claim, (claimedTask{}, false, nil) when no Task is available, and
// (claimedTask{}, false, err) on failure. Bad arguments and an already-ended ctx fail before any
// Datastore call. Any failure before Commit rolls back; a failed Commit is reported as an error
// even though the claim may have been stored. Errors never contain the payload or Lease token, and
// past validation they keep ctx.Err() matchable once ctx has ended.
func claimTask(ctx context.Context, ds claimDatastore, workerIdentity string, leaseTTLSeconds int) (_ claimedTask, _ bool, err error) {
	if inputErr := validateClaimInput(ds, workerIdentity, leaseTTLSeconds); inputErr != nil {
		return claimedTask{}, false, inputErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return claimedTask{}, false, fmt.Errorf("worker: claim: %w", ctxErr)
	}

	leaseToken := uuid.NewV4()
	tx, err := ds.BeginTx(ctx, nil)
	if err != nil {
		return claimedTask{}, false, wrapClaimError(ctx, "begin", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		if rbErr := db.RollbackUnlessDone(tx); rbErr != nil {
			err = errors.Join(err, fmt.Errorf("worker: claim: rollback: %w", rbErr))
		}
	}()

	var task claimedTask
	claimed := true
	scanErr := tx.QueryRowContext(ctx, claimStatement, workerIdentity, leaseToken, leaseTTLSeconds).
		Scan(&task.id, &task.payload, &task.leaseToken, &task.attemptCount, &task.workflowID)
	switch {
	case errors.Is(scanErr, sql.ErrNoRows):
		claimed = false
	case scanErr != nil:
		return claimedTask{}, false, wrapClaimError(ctx, "statement", scanErr)
	}

	if commitErr := tx.Commit(); commitErr != nil {
		return claimedTask{}, false, wrapClaimError(ctx, "commit", commitErr)
	}
	committed = true
	if !claimed {
		return claimedTask{}, false, nil
	}
	return task, true, nil
}

// validateClaimInput returns the first failed check, wrapped in errInvalidClaimInput, in order: ds
// nil, identity blank, identity over maxWorkerIdentityLength runes, Lease TTL not positive. A typed
// nil pointer inside ds is not caught; the Daemon nil-checks the Main pool before calling.
func validateClaimInput(ds claimDatastore, workerIdentity string, leaseTTLSeconds int) error {
	switch problem := workerIdentityProblem(workerIdentity); {
	case ds == nil:
		return fmt.Errorf("%w: Datastore handle is nil", errInvalidClaimInput)
	case problem != "":
		return fmt.Errorf("%w: %s", errInvalidClaimInput, problem)
	case leaseTTLSeconds <= 0:
		return fmt.Errorf("%w: Lease TTL must be greater than 0 (got %d)", errInvalidClaimInput, leaseTTLSeconds)
	default:
		return nil
	}
}

// wrapClaimError prefixes err with "worker: claim: <step>:" and, once ctx has ended, adds ctx.Err()
// to the chain, since database/sql may report sql.ErrTxDone instead of the context error.
func wrapClaimError(ctx context.Context, step string, err error) error {
	return fmt.Errorf("worker: claim: %s: %w", step, db.JoinContextError(ctx, err))
}

// newWorkerIdentity returns "<host name>-<suffix>". The suffix, crypto/rand.Text() (26 base32
// characters, 130 bits), makes the identity unique; the host name is only for readability. It
// returns the suffix alone if the host name is unavailable, blank or not valid UTF-8, and cuts a
// long host name at a rune boundary so the result fits maxWorkerIdentityLength.
func newWorkerIdentity(hostname func() (string, error)) string {
	suffix := rand.Text()
	host, err := hostname()
	prefix := strings.TrimSpace(host)
	if err != nil || prefix == "" || !utf8.ValidString(prefix) {
		return suffix
	}
	maxPrefix := maxWorkerIdentityLength - 1 - len(suffix)
	if utf8.RuneCountInString(prefix) > maxPrefix {
		prefix = string([]rune(prefix)[:maxPrefix])
	}
	return prefix + "-" + suffix
}
