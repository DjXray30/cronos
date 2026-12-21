//go:build integration && !race

package workflow_test

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"cronos/internal/workflow"
)

// timingPayload is one JSON object serialized to exactly 1,024 bytes.
func timingPayload(t *testing.T) json.RawMessage {
	t.Helper()
	const size = 1024
	prefix, suffix := `{"data":"`, `"}`
	p := json.RawMessage(prefix + strings.Repeat("x", size-len(prefix)-len(suffix)) + suffix)
	if len(p) != size || !json.Valid(p) {
		t.Fatalf("payload length = %d (valid %v), want %d", len(p), json.Valid(p), size)
	}
	return p
}

// TestInsert_Timing reports insertion medians against the insertion time targets.
// It is a reported measurement: it fails only on correctness, never on elapsed time.
func TestInsert_Timing(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	payload := timingPayload(t)

	type shape struct {
		name  string
		build func(key string, n int) workflow.NewWorkflow
		edges func(n int) int
	}
	shapes := []shape{
		{name: "fan-in", build: fanIn, edges: func(n int) int { return n - 1 }},
		{
			name:  "parallel-chains",
			build: func(key string, n int) workflow.NewWorkflow { return parallelChains(key, n, 50) },
			edges: func(n int) int { return n - n/50 },
		},
	}
	targets := map[int]time.Duration{1_000: time.Second, 10_000: 5 * time.Second}
	const timedRuns = 5

	var summary strings.Builder
	summary.WriteString("| Shape | N | Median | Target | Result |\n|---|---|---|---|---|\n")
	for _, s := range shapes {
		for _, n := range []int{1_000, 10_000} {
			durations := make([]time.Duration, 0, timedRuns)
			for run := range timedRuns + 1 {
				key := newUUID()
				in := s.build(key, n)
				for i := range in.Tasks {
					in.Tasks[i].Payload = payload
				}
				mustValidate(t, in)

				begin := time.Now()
				_, err := store.Insert(ctx, db, in)
				elapsed := time.Since(begin)
				if err != nil {
					t.Fatalf("%s N=%d: Insert() = %v", s.name, n, err)
				}
				assertCounts(t, countByKey(ctx, t, db, key), rowCounts{1, n, s.edges(n)})
				if run > 0 { // run 0 is the discarded warm-up
					durations = append(durations, elapsed)
				}
			}
			slices.Sort(durations)
			median := durations[len(durations)/2]
			target := targets[n]
			result := "met"
			if median >= target {
				result = "MISSED"
			}
			fmt.Printf("store insertion median: shape=%s n=%d median=%s target=%s %s\n", s.name, n, median, target, result)
			if result == "MISSED" {
				fmt.Printf("::warning title=Store insertion target missed::%s N=%d median=%s target=%s\n", s.name, n, median, target)
			}
			fmt.Fprintf(&summary, "| %s | %d | %s | %s | %s |\n", s.name, n, median, target, result)
		}
	}

	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatalf("open step summary: %v", err)
		}
		defer f.Close()
		if _, err := f.WriteString("### Store insertion medians\n\n" + summary.String()); err != nil {
			t.Fatalf("write step summary: %v", err)
		}
	}
}
