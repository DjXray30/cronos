// The claim gate implements TDD §9 step 2, stop accepting new Task claims: once the main loop
// observes the stop, no claim attempt sends a claim statement. Tasks claimed before then still
// drain.

package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"cronos/internal/db"
)

// errClaimGateClosed is returned by gatedClaimDatastore.BeginTx when the gate is closed at Read A
// or Read B and nothing is left open: no transaction was begun, or it was rolled back. The caller
// reports it as outcome stopped. A failed rollback is returned as a separate error that does not
// wrap this one, so that attempt reports failed instead.
var errClaimGateClosed = errors.New("worker: claim gate closed")

// gatedClaimDatastore wraps the Main pool for one claim attempt and reads the claim gate twice:
// before the claim transaction begins (Read A) and after it begins, just before the claim
// statement (Read B). The claim statement can only run on a transaction BeginTx returned, so a
// closed gate at either read means it is never sent. Read B is the cut-off: a claim statement whose
// Read B found the gate open counts as sent before the stop, and its Task drains normally. With the
// gate open, it behaves exactly like ds.
type gatedClaimDatastore struct {
	ds       claimDatastore
	gateOpen func() bool
}

// BeginTx returns a transaction only if the gate is open at both Read A and Read B. Closed at
// Read A, it returns errClaimGateClosed without calling ds. Closed at Read B, it rolls the
// transaction back and returns errClaimGateClosed, or the wrapped rollback error if that fails. A
// begin error is returned unchanged, without reading the gate again.
func (g gatedClaimDatastore) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	if !g.gateOpen() {
		return nil, errClaimGateClosed
	}
	tx, err := g.ds.BeginTx(ctx, opts)
	if err != nil {
		return nil, err //nolint:wrapcheck // as-is: claimTask adds "worker: claim: begin:", and an open gate must not change the error
	}
	if !g.gateOpen() {
		if rbErr := db.RollbackUnlessDone(tx); rbErr != nil {
			return nil, fmt.Errorf("rollback after the claim gate closed: %w", rbErr)
		}
		return nil, errClaimGateClosed
	}
	return tx, nil
}

// closeClaimGate closes the claim gate for good; later calls do nothing. It is safe to call while
// a claim attempt is reading the gate.
func (d *Daemon) closeClaimGate() {
	d.claimGateClosed.Store(true)
}

// claimGateIsOpen reports whether the claim gate is still open. Once it returns false it always
// will. It is safe for concurrent use.
func (d *Daemon) claimGateIsOpen() bool {
	return !d.claimGateClosed.Load()
}
