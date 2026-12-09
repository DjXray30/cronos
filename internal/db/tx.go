package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// JoinContextError keeps a cancelled or expired ctx detectable with errors.Is. database/sql can
// report another error, such as sql.ErrTxDone, after cancellation, so when ctx has ended and err
// does not already match ctx.Err(), it returns both wrapped as "<ctx err>: <err>". Otherwise it
// returns err unchanged; a nil err stays nil.
func JoinContextError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return fmt.Errorf("%w: %w", ctxErr, err)
	}
	return err
}

// RollbackUnlessDone rolls tx back, treating sql.ErrTxDone as success: it only means the
// transaction already ended, by Commit or by database/sql's own rollback on cancellation. That
// makes it safe to defer unconditionally.
func RollbackUnlessDone(tx *sql.Tx) error {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return err //nolint:wrapcheck // callers wrap it with their own "<op>: rollback:" prefix
	}
	return nil
}
