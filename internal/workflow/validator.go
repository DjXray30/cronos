package workflow

import (
	"errors"
	"fmt"
)

// maxNodeCount is the most Tasks a Workflow may contain.
const maxNodeCount = 10_000

// maxDAGDepth is the longest allowed prerequisite chain, counted in Tasks (not edges).
const maxDAGDepth = 50

var (
	// ErrMaxNodeCountExceeded indicates a Workflow with more than maxNodeCount Tasks.
	ErrMaxNodeCountExceeded = errors.New("maximum node count exceeded")

	// ErrInvalidGraph indicates a Workflow whose dependency graph cannot be built as submitted:
	// no Tasks, a duplicate Task ID, an unknown prerequisite or a repeated prerequisite.
	ErrInvalidGraph = errors.New("invalid graph")

	// ErrCycleDetected indicates a Workflow whose Tasks depend on each other in a loop.
	ErrCycleDetected = errors.New("cycle detected")

	// ErrMaxDepthExceeded indicates a Workflow whose longest prerequisite chain is >50 Tasks long.
	ErrMaxDepthExceeded = errors.New("maximum DAG depth exceeded")
)

// TaskDefinition describes a Task reduced to the fields that validation needs.
type TaskDefinition struct {
	// ID is opaque, unique (within submission), and compared exactly.
	// An empty string is a valid identifier.
	ID string
	// Prerequisites lists the IDs of the Tasks this Task depends on. Each entry must:
	// - match an ID in the same submission, and
	// - appear at most once in any list.
	// A self-reference is allowed structurally and is then rejected as a cycle.
	Prerequisites []string
}

// ValidateGraph checks a submitted Workflow in a fixed order and stops at the first failure:
// node count -> graph structure -> cycle -> max depth.
func ValidateGraph(tasks []TaskDefinition) error {
	if len(tasks) > maxNodeCount {
		return fmt.Errorf("workflow has %d tasks, exceeding the limit of %d: %w", len(tasks), maxNodeCount, ErrMaxNodeCountExceeded)
	}
	prereqs, err := buildPrerequisiteGraph(tasks)
	if err != nil {
		return err
	}
	if i, found := findCycle(prereqs); found {
		return fmt.Errorf("task %q is on a dependency cycle: %w", tasks[i].ID, ErrCycleDetected)
	}
	if i, found := findTaskBeyondMaxDepth(prereqs); found {
		return fmt.Errorf("task %q is more than %d tasks deep: %w", tasks[i].ID, maxDAGDepth, ErrMaxDepthExceeded)
	}
	return nil
}

// visitState is a per-Task progress marker for cycle-detection.
type visitState uint8

const (
	// unvisited means the traversal has not reached the Task yet.
	unvisited visitState = iota
	// visiting means the Task's prerequisites are still being explored.
	visiting
	// visited means the Task and all its prerequisites are fully explored.
	visited
)

// buildPrerequisiteGraph:
//   - runs structural checks and reports the first offence in submission order.
//     Check order: no Tasks -> duplicate ID (pass 1) -> unknown or duplicate prerequisites (pass 2).
//   - if they pass, returns a map from Tasks to indices, prereqs,
//     where prereqs[i] lists the indices of Task i's prerequisites.
func buildPrerequisiteGraph(tasks []TaskDefinition) ([][]int, error) {
	if len(tasks) == 0 {
		return nil, fmt.Errorf("workflow has no tasks: %w", ErrInvalidGraph)
	}

	indexByID := make(map[string]int, len(tasks))
	for i := range tasks {
		if _, dup := indexByID[tasks[i].ID]; dup {
			return nil, fmt.Errorf("task id %q is declared more than once: %w", tasks[i].ID, ErrInvalidGraph)
		}
		indexByID[tasks[i].ID] = i
	}

	prereqs := make([][]int, len(tasks))
	// listedBy[j] holds 1 + the index of the last task that listed j, or 0 if none has.
	// listedBy[j] == i + 1 implies tasks[j].ID is duplicated in tasks[i].Prerequisites.
	// Avoids allocating or O(n) clearing seen := make(map[int]bool) inside outer loop.
	listedBy := make([]int, len(tasks))
	for i := range tasks {
		prereqs[i] = make([]int, 0, len(tasks[i].Prerequisites))
		for _, id := range tasks[i].Prerequisites {
			j, ok := indexByID[id]
			if !ok {
				return nil, fmt.Errorf("task %q depends on unknown task %q: %w", tasks[i].ID, id, ErrInvalidGraph)
			}
			if listedBy[j] == i+1 {
				return nil, fmt.Errorf("task %q lists prerequisite %q more than once: %w", tasks[i].ID, id, ErrInvalidGraph)
			}
			listedBy[j] = i + 1
			prereqs[i] = append(prereqs[i], j)
		}
	}
	return prereqs, nil
}

// findCycle runs three-color depth-first search on prereqs for a directed cycle.
// Returns (i, true) for the first Task i reached that is still visiting, or (0, false) if acyclic.
func findCycle(prereqs [][]int) (int, bool) {
	state := make([]visitState, len(prereqs))

	// Recursion depth is bounded by the Task count, which the node-count
	// check caps at maxNodeCount (R-05).
	var visit func(i int) (int, bool)
	visit = func(i int) (int, bool) {
		state[i] = visiting
		for _, j := range prereqs[i] {
			switch state[j] {
			case visiting:
				return j, true
			case unvisited:
				if c, found := visit(j); found {
					return c, true
				}
			case visited:
				// Already fully explored: no cycle runs through it.
			}
		}
		state[i] = visited
		return 0, false
	}

	for i := range prereqs {
		if state[i] == unvisited {
			if c, found := visit(i); found {
				return c, true
			}
		}
	}
	return 0, false
}

// findTaskBeyondMaxDepth computes each Task's depth through Kahn's algorithm.
// Returns (i, true) for the first Task i deeper than maxDAGdepth, else (0, false).
func findTaskBeyondMaxDepth(prereqs [][]int) (int, bool) {
	dependents := make([][]int, len(prereqs))
	unresolved := make([]int, len(prereqs))
	for i := range prereqs {
		unresolved[i] = len(prereqs[i])
		for _, p := range prereqs[i] {
			dependents[p] = append(dependents[p], i)
		}
	}

	level := make([]int, 0, len(prereqs))
	for i := range prereqs {
		if unresolved[i] == 0 {
			level = append(level, i)
		}
	}

	depth := make([]int, len(prereqs))
	for d := 1; len(level) > 0; d++ {
		var next []int
		for _, i := range level {
			depth[i] = d
			for _, k := range dependents[i] {
				unresolved[k]--
				if unresolved[k] == 0 {
					next = append(next, k)
				}
			}
		}
		level = next
	}

	for i, d := range depth {
		if d > maxDAGDepth {
			return i, true
		}
	}
	return 0, false
}
