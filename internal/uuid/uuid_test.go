package uuid_test

import (
	"regexp"
	"testing"

	"cronos/internal/uuid"
)

var v4Pattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestNewV4(t *testing.T) {
	t.Parallel()
	const calls = 1000
	seen := make(map[string]struct{}, calls)
	for range calls {
		id := uuid.NewV4()
		if !v4Pattern.MatchString(id) {
			t.Fatalf("NewV4() = %q, want a lowercase version-4 RFC 9562 UUID", id)
		}
		seen[id] = struct{}{}
	}
	if len(seen) != calls {
		t.Fatalf("NewV4() returned %d distinct values in %d calls, want %d", len(seen), calls, calls)
	}
}
