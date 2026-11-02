package workflow

import (
	"errors"
	"math/rand/v2"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// taskID returns the generated ID of the i-th Task.
func taskID(i int) string { return "t" + strconv.Itoa(i) }

// linearChain returns t0 … t(n-1) root-first, where t(i) depends only on t(i-1).
func linearChain(n int) []TaskDefinition {
	tasks := make([]TaskDefinition, n)
	for i := range n {
		tasks[i].ID = taskID(i)
		if i > 0 {
			tasks[i].Prerequisites = []string{taskID(i - 1)}
		}
	}
	return tasks
}

// fanIn returns n-1 root Tasks and a final Task that depends on all of them.
func fanIn(n int) []TaskDefinition {
	tasks := make([]TaskDefinition, n)
	prereqs := make([]string, 0, n-1)
	for i := range n - 1 {
		tasks[i].ID = taskID(i)
		prereqs = append(prereqs, taskID(i))
	}
	tasks[n-1] = TaskDefinition{ID: taskID(n - 1), Prerequisites: prereqs}
	return tasks
}

// fanOut returns the root t0 and n-1 Tasks that each depend only on t0.
func fanOut(n int) []TaskDefinition {
	tasks := make([]TaskDefinition, n)
	for i := range n {
		tasks[i].ID = taskID(i)
		if i > 0 {
			tasks[i].Prerequisites = []string{taskID(0)}
		}
	}
	return tasks
}

// independentTasks returns n Tasks with no prerequisites.
func independentTasks(n int) []TaskDefinition {
	tasks := make([]TaskDefinition, n)
	for i := range n {
		tasks[i].ID = taskID(i)
	}
	return tasks
}

// reversed returns a new slice holding tasks in the opposite order.
func reversed(tasks []TaskDefinition) []TaskDefinition {
	out := make([]TaskDefinition, len(tasks))
	for i := range tasks {
		out[len(tasks)-1-i] = tasks[i]
	}
	return out
}

// shuffled returns a new slice holding tasks in a fixed-seed random order.
func shuffled(tasks []TaskDefinition) []TaskDefinition {
	out := make([]TaskDefinition, len(tasks))
	copy(out, tasks)
	rng := rand.New(rand.NewPCG(1, 2))
	rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

var allKinds = []error{ErrMaxNodeCountExceeded, ErrInvalidGraph, ErrCycleDetected, ErrMaxDepthExceeded}

// assertValidation checks that err is nil when wantErr is nil, and otherwise
// that err matches wantErr and no other kind and contains every wantSubstrings entry.
func assertValidation(t *testing.T, err, wantErr error, wantSubstrings ...string) {
	t.Helper()
	if wantErr == nil {
		if err != nil {
			t.Fatalf("ValidateGraph() = %v, want nil", err)
		}
		return
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("ValidateGraph() = %v, want error wrapping %v", err, wantErr)
	}
	for _, k := range allKinds {
		if !errors.Is(k, wantErr) && errors.Is(err, k) {
			t.Errorf("ValidateGraph() = %v, also matches %v; want exactly one kind", err, k)
		}
	}
	for _, s := range wantSubstrings {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("ValidateGraph() message %q does not contain %q", err.Error(), s)
		}
	}
}

// diamond returns A as the root, B and C depending on A, and D depending on B and C.
func diamond() []TaskDefinition {
	return []TaskDefinition{
		{ID: "A"},
		{ID: "B", Prerequisites: []string{"A"}},
		{ID: "C", Prerequisites: []string{"A"}},
		{ID: "D", Prerequisites: []string{"B", "C"}},
	}
}

// TC-U-003 → TC-04 (validator portion).
func TestValidateGraph_Cycles(t *testing.T) {
	tests := []struct {
		name           string
		tasks          []TaskDefinition
		wantErr        error
		wantSubstrings []string
	}{
		{
			name: "US1-AS1 two-task cycle",
			tasks: []TaskDefinition{
				{ID: "A", Prerequisites: []string{"B"}},
				{ID: "B", Prerequisites: []string{"A"}},
			},
			wantErr:        ErrCycleDetected,
			wantSubstrings: []string{`"A"`},
		},
		{
			name:           "US1-AS2 self-dependency",
			tasks:          []TaskDefinition{{ID: "A", Prerequisites: []string{"A"}}},
			wantErr:        ErrCycleDetected,
			wantSubstrings: []string{`"A"`},
		},
		{
			name: "US1-AS3 three-task loop in valid workflow",
			tasks: []TaskDefinition{
				{ID: "R"},
				{ID: "S", Prerequisites: []string{"R"}},
				{ID: "A", Prerequisites: []string{"B"}},
				{ID: "B", Prerequisites: []string{"C"}},
				{ID: "C", Prerequisites: []string{"A"}},
			},
			wantErr: ErrCycleDetected,
		},
		{
			name:  "US1-AS4 diamond accepted",
			tasks: diamond(),
		},
		{
			name: "US1-AS5 cycle in one disconnected part",
			tasks: []TaskDefinition{
				{ID: "P"},
				{ID: "Q", Prerequisites: []string{"P"}},
				{ID: "X", Prerequisites: []string{"Y"}},
				{ID: "Y", Prerequisites: []string{"X"}},
			},
			wantErr: ErrCycleDetected,
		},
		{
			name: "cycle with no root",
			tasks: []TaskDefinition{
				{ID: "A", Prerequisites: []string{"C"}},
				{ID: "B", Prerequisites: []string{"A"}},
				{ID: "C", Prerequisites: []string{"B"}},
			},
			wantErr: ErrCycleDetected,
		},
		{
			name:  "single task accepted",
			tasks: []TaskDefinition{{ID: "A"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidation(t, ValidateGraph(tt.tasks), tt.wantErr, tt.wantSubstrings...)
		})
	}
}

// TC-U-004 → TC-27 (validator portion), TC-52.
func TestValidateGraph_InvalidGraph(t *testing.T) {
	tests := []struct {
		name           string
		tasks          []TaskDefinition
		wantErr        error
		wantSubstrings []string
	}{
		{
			name: "US2-AS1 dangling reference",
			tasks: []TaskDefinition{
				{ID: "A", Prerequisites: []string{"C"}},
				{ID: "B"},
			},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{`"A"`, `"C"`},
		},
		{
			name:           "US2-AS2 empty workflow (nil)",
			tasks:          nil,
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{"no tasks"},
		},
		{
			name:           "US2-AS2 empty workflow (empty slice)",
			tasks:          []TaskDefinition{},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{"no tasks"},
		},
		{
			name:           "US2-AS3 duplicate id",
			tasks:          []TaskDefinition{{ID: "X"}, {ID: "Y"}, {ID: "X"}},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{`"X"`},
		},
		{
			name: "US2-AS4 duplicate prerequisite",
			tasks: []TaskDefinition{
				{ID: "B"},
				{ID: "A", Prerequisites: []string{"B", "B"}},
			},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{`"A"`, `"B"`, "more than once"},
		},
		{
			name: "US2-AS5 dangling wins over cycle",
			tasks: []TaskDefinition{
				{ID: "A", Prerequisites: []string{"B"}},
				{ID: "B", Prerequisites: []string{"A"}},
				{ID: "C", Prerequisites: []string{"missing"}},
			},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{`"missing"`},
		},
		{
			name: "FR-006 case-sensitive ids",
			tasks: []TaskDefinition{
				{ID: "a"},
				{ID: "B", Prerequisites: []string{"A"}},
			},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{`"B"`, `"A"`},
		},
		{
			name: "duplicate id wins over earlier dangling",
			tasks: []TaskDefinition{
				{ID: "A", Prerequisites: []string{"missing"}},
				{ID: "B"},
				{ID: "B"},
			},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{"declared more than once", `"B"`},
		},
		{
			name: "empty-string id accepted",
			tasks: []TaskDefinition{
				{ID: ""},
				{ID: "A", Prerequisites: []string{""}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidation(t, ValidateGraph(tt.tasks), tt.wantErr, tt.wantSubstrings...)
		})
	}
}

// oversizedWithCycleAndDangling returns 10,001 Tasks where t0 depends on itself and t1 on a missing Task.
func oversizedWithCycleAndDangling() []TaskDefinition {
	tasks := independentTasks(10001)
	tasks[0].Prerequisites = []string{"t0"}
	tasks[1].Prerequisites = []string{"missing"}
	return tasks
}

// TC-U-005 → TC-50.
func TestValidateGraph_NodeCount(t *testing.T) {
	tests := []struct {
		name           string
		tasks          []TaskDefinition
		wantErr        error
		wantSubstrings []string
	}{
		{
			name:  "US3-AS1 exactly 10000 accepted",
			tasks: independentTasks(10000),
		},
		{
			name:           "US3-AS2 10001 rejected",
			tasks:          independentTasks(10001),
			wantErr:        ErrMaxNodeCountExceeded,
			wantSubstrings: []string{"10000", "10001"},
		},
		{
			name:           "US3-AS3 count checked first",
			tasks:          oversizedWithCycleAndDangling(),
			wantErr:        ErrMaxNodeCountExceeded,
			wantSubstrings: []string{"10001"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidation(t, ValidateGraph(tt.tasks), tt.wantErr, tt.wantSubstrings...)
		})
	}
}

// chainWithShortcut returns a 50-Task chain plus X, which depends on the root t0 and on the last Task t49.
func chainWithShortcut() []TaskDefinition {
	return append(linearChain(50), TaskDefinition{ID: "X", Prerequisites: []string{"t0", "t49"}})
}

// TC-U-006 → TC-51.
func TestValidateGraph_Depth(t *testing.T) {
	tests := []struct {
		name           string
		tasks          []TaskDefinition
		wantErr        error
		wantSubstrings []string
	}{
		{
			name:  "US4-AS1 chain of 50 accepted",
			tasks: linearChain(50),
		},
		{
			name:           "US4-AS2 chain of 51 rejected",
			tasks:          linearChain(51),
			wantErr:        ErrMaxDepthExceeded,
			wantSubstrings: []string{"more than 50 tasks deep", `"t50"`},
		},
		{
			name:           "US4-AS3 chain of 51 reversed",
			tasks:          reversed(linearChain(51)),
			wantErr:        ErrMaxDepthExceeded,
			wantSubstrings: []string{"more than 50 tasks deep"},
		},
		{
			name:           "US4-AS3 chain of 51 shuffled",
			tasks:          shuffled(linearChain(51)),
			wantErr:        ErrMaxDepthExceeded,
			wantSubstrings: []string{"more than 50 tasks deep"},
		},
		{
			name:           "US4-AS4 longest path wins",
			tasks:          chainWithShortcut(),
			wantErr:        ErrMaxDepthExceeded,
			wantSubstrings: []string{`"X"`},
		},
		{
			name:  "US4-AS5 wide workflow accepted",
			tasks: independentTasks(10000),
		},
		{
			name:  "diamond depth 3 accepted",
			tasks: diamond(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidation(t, ValidateGraph(tt.tasks), tt.wantErr, tt.wantSubstrings...)
		})
	}
}

// FR-016 (a); TC-50 step 4, TC-51 steps 4–5.
func TestValidateGraph_SparseExtremes(t *testing.T) {
	tests := []struct {
		name           string
		tasks          []TaskDefinition
		wantErr        error
		wantSubstrings []string
	}{
		{
			name:           "chain root-first",
			tasks:          linearChain(10000),
			wantErr:        ErrMaxDepthExceeded,
			wantSubstrings: []string{`"t50"`},
		},
		{
			name:           "chain leaf-first",
			tasks:          reversed(linearChain(10000)),
			wantErr:        ErrMaxDepthExceeded,
			wantSubstrings: []string{`"t9999"`},
		},
		{
			name:  "fan-in 9999",
			tasks: fanIn(10000),
		},
		{
			name:  "fan-out 9999",
			tasks: fanOut(10000),
		},
		{
			name:  "independent 10000",
			tasks: independentTasks(10000),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidation(t, ValidateGraph(tt.tasks), tt.wantErr, tt.wantSubstrings...)
		})
	}
}

// chainWithSwappedTail returns a 52-Task chain with t51 listed before t50.
func chainWithSwappedTail() []TaskDefinition {
	tasks := linearChain(52)
	tasks[50], tasks[51] = tasks[51], tasks[50]
	return tasks
}

// FR-012, FR-016 (c); TC-53.
func TestValidateGraph_ReportingRules(t *testing.T) {
	tests := []struct {
		name           string
		tasks          []TaskDefinition
		wantErr        error
		wantSubstrings []string
		notSubstrings  []string
	}{
		{
			name:           "rule a first repeated id",
			tasks:          []TaskDefinition{{ID: "X"}, {ID: "Y"}, {ID: "X"}, {ID: "Y"}},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{`"X"`},
			notSubstrings:  []string{`"Y"`},
		},
		{
			name: "rule b first faulty task and entry",
			tasks: []TaskDefinition{
				{ID: "P"},
				{ID: "A", Prerequisites: []string{"P", "ghost", "P"}},
				{ID: "Z", Prerequisites: []string{"other"}},
			},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{`task "A" depends on unknown task "ghost"`},
			notSubstrings:  []string{`"other"`, "more than once"},
		},
		{
			name: "rule c first visiting task",
			tasks: []TaskDefinition{
				{ID: "A", Prerequisites: []string{"B"}},
				{ID: "B", Prerequisites: []string{"A"}},
				{ID: "C", Prerequisites: []string{"D"}},
				{ID: "D", Prerequisites: []string{"C"}},
			},
			wantErr:        ErrCycleDetected,
			wantSubstrings: []string{`"A"`},
			notSubstrings:  []string{`"C"`},
		},
		{
			name:           "rule d first deep task in submission order",
			tasks:          chainWithSwappedTail(),
			wantErr:        ErrMaxDepthExceeded,
			wantSubstrings: []string{`"t51"`},
			notSubstrings:  []string{`"t50"`},
		},
		{
			name:           "control characters escaped",
			tasks:          []TaskDefinition{{ID: "a\nb", Prerequisites: []string{"missing"}}},
			wantErr:        ErrInvalidGraph,
			wantSubstrings: []string{`"a\nb"`},
			notSubstrings:  []string{"\n"},
		},
		{
			name:           "node count message states numbers",
			tasks:          independentTasks(10001),
			wantErr:        ErrMaxNodeCountExceeded,
			wantSubstrings: []string{"10000", "10001"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateGraph(tt.tasks)
			assertValidation(t, err, tt.wantErr, tt.wantSubstrings...)
			for _, s := range tt.notSubstrings {
				if strings.Contains(err.Error(), s) {
					t.Errorf("ValidateGraph() message %q contains %q, want it absent", err.Error(), s)
				}
			}
		})
	}
}

// cloneTasks returns a deep copy of tasks with new Prerequisites slices.
func cloneTasks(t *testing.T, tasks []TaskDefinition) []TaskDefinition {
	t.Helper()
	out := make([]TaskDefinition, len(tasks))
	for i := range tasks {
		out[i].ID = tasks[i].ID
		if tasks[i].Prerequisites != nil {
			out[i].Prerequisites = append([]string(nil), tasks[i].Prerequisites...)
		}
	}
	return out
}

// FR-002, FR-016 (d); TC-53.
func TestValidateGraph_DoesNotModifyInput(t *testing.T) {
	tests := []struct {
		name  string
		tasks []TaskDefinition
	}{
		{name: "accepted diamond", tasks: diamond()},
		{
			name: "cycle",
			tasks: []TaskDefinition{
				{ID: "A", Prerequisites: []string{"B"}},
				{ID: "B", Prerequisites: []string{"A"}},
			},
		},
		{
			name: "duplicate prerequisite",
			tasks: []TaskDefinition{
				{ID: "B"},
				{ID: "A", Prerequisites: []string{"B", "B"}},
			},
		},
		{name: "too deep", tasks: shuffled(linearChain(51))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := cloneTasks(t, tt.tasks)
			if err := ValidateGraph(tt.tasks); err != nil {
				t.Logf("ValidateGraph() = %v", err)
			}
			if !reflect.DeepEqual(tt.tasks, want) {
				t.Errorf("ValidateGraph() modified its input: got %v, want %v", tt.tasks, want)
			}
		})
	}
}

// sameOutcome reports whether got and want are both nil or have identical messages.
func sameOutcome(t *testing.T, got, want error) bool {
	t.Helper()
	if got == nil || want == nil {
		return got == nil && want == nil
	}
	return got.Error() == want.Error()
}

// FR-003, FR-016 (e), SC-004; TC-53.
func TestValidateGraph_Deterministic(t *testing.T) {
	const repeats = 100
	tests := []struct {
		name  string
		tasks []TaskDefinition
	}{
		{name: "accepted diamond", tasks: diamond()},
		{name: "node count", tasks: independentTasks(10001)},
		{
			name:  "dangling",
			tasks: []TaskDefinition{{ID: "A", Prerequisites: []string{"missing"}}},
		},
		{
			name: "cycle",
			tasks: []TaskDefinition{
				{ID: "A", Prerequisites: []string{"B"}},
				{ID: "B", Prerequisites: []string{"A"}},
			},
		},
		{name: "too deep", tasks: shuffled(linearChain(51))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := ValidateGraph(tt.tasks)
			for i := range repeats {
				if got := ValidateGraph(tt.tasks); !sameOutcome(t, got, want) {
					t.Fatalf("call %d: ValidateGraph() = %v, want %v", i, got, want)
				}
			}
		})
	}
}

// FR-002 concurrent use; TC-53.
func TestValidateGraph_ConcurrentUse(t *testing.T) {
	const goroutines = 16
	tests := []struct {
		name  string
		tasks []TaskDefinition
	}{
		{name: "accepted fan-in", tasks: fanIn(10000)},
		{name: "rejected leaf-first chain", tasks: reversed(linearChain(10000))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := ValidateGraph(tt.tasks)
			results := make([]error, goroutines)
			var wg sync.WaitGroup
			for g := range goroutines {
				wg.Go(func() { results[g] = ValidateGraph(tt.tasks) })
			}
			wg.Wait()

			for g, got := range results {
				if !sameOutcome(t, got, want) {
					t.Errorf("goroutine %d: ValidateGraph() = %v, want %v", g, got, want)
				}
				for _, k := range allKinds {
					if errors.Is(got, k) != errors.Is(want, k) {
						t.Errorf("goroutine %d: ValidateGraph() = %v, kind differs from %v", g, got, want)
					}
				}
			}
		})
	}
}

// SC-003: each sparse extreme must stay well under 50 ms/op.
func BenchmarkValidateGraph(b *testing.B) {
	benchmarks := []struct {
		name    string
		tasks   []TaskDefinition
		wantErr error
	}{
		{name: "chain_root_first", tasks: linearChain(10000), wantErr: ErrMaxDepthExceeded},
		{name: "chain_leaf_first", tasks: reversed(linearChain(10000)), wantErr: ErrMaxDepthExceeded},
		{name: "fan_in", tasks: fanIn(10000)},
		{name: "fan_out", tasks: fanOut(10000)},
		{name: "independent", tasks: independentTasks(10000)},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			var err error
			for b.Loop() {
				err = ValidateGraph(bm.tasks)
			}
			if bm.wantErr == nil && err != nil || bm.wantErr != nil && !errors.Is(err, bm.wantErr) {
				b.Fatalf("ValidateGraph() = %v, want %v", err, bm.wantErr)
			}
		})
	}
}
