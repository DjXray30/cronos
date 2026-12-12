// Step-error wrapping shared by the Worker's Datastore steps: claim, Lease renewal, backoff scan
// and reap.

package worker

import (
	"context"
	"fmt"

	"cronos/internal/db"
)

// wrapStepError prefixes err with "worker: <scope>: <step>:" and, once ctx has ended, joins
// ctx.Err(). A driver may report a cancelled or timed-out statement with an error that does not
// wrap the context's, so without the join a bound timeout or a stop would not match errors.Is. err
// itself always stays matchable.
func wrapStepError(ctx context.Context, scope, step string, err error) error {
	return fmt.Errorf("worker: %s: %s: %w", scope, step, db.JoinContextError(ctx, err))
}
