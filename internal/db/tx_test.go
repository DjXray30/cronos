package db_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"cronos/internal/db"
)

var errDatastore = errors.New("datastore failure")

func TestJoinContextError(t *testing.T) {
	t.Parallel()
	errAlreadyCancelled := errors.Join(context.Canceled, errDatastore)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Hour))
	t.Cleanup(cancelExpired)
	contexts := map[string]context.Context{"live": context.Background(), "cancelled": cancelled, "expired": expired}

	cases := []struct {
		name      string
		ctx       string
		err       error
		wantSame  bool
		wantNil   bool
		wantText  string
		wantMatch []error
	}{
		{name: "live context", ctx: "live", err: errDatastore, wantSame: true},
		{
			name:      "cancelled context, non-matching error",
			ctx:       "cancelled",
			err:       errDatastore,
			wantText:  "context canceled: datastore failure",
			wantMatch: []error{context.Canceled, errDatastore},
		},
		{name: "cancelled context, matching error", ctx: "cancelled", err: errAlreadyCancelled, wantSame: true},
		{
			name:      "expired deadline",
			ctx:       "expired",
			err:       errDatastore,
			wantText:  "context deadline exceeded: datastore failure",
			wantMatch: []error{context.DeadlineExceeded, errDatastore},
		},
		{name: "cancelled context, nil error", ctx: "cancelled", err: nil, wantNil: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := db.JoinContextError(contexts[tc.ctx], tc.err)
			switch {
			case tc.wantNil:
				if got != nil {
					t.Fatalf("JoinContextError() = %v, want nil", got)
				}
				return
			case tc.wantSame:
				if any(got) != any(tc.err) { // identity, not errors.Is, is the property under test
					t.Fatalf("JoinContextError() = %v, want the same error value %v", got, tc.err)
				}
				return
			}
			if got.Error() != tc.wantText {
				t.Fatalf("JoinContextError().Error() = %q, want %q", got.Error(), tc.wantText)
			}
			for _, target := range tc.wantMatch {
				if !errors.Is(got, target) {
					t.Fatalf("errors.Is(%v, %v) = false, want true", got, target)
				}
			}
		})
	}
}
