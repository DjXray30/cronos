package task

import (
	"errors"
	"fmt"
	"slices"
)

// State represents the lifecycle phase of a Task.
type State string

const (
	// StatePending represents an instantiated but blocked Task, awaiting success of prerequisite Tasks.
	StatePending State = "Pending"

	// StateEligible indicates that the Task is worker-acquirable under DB lease, since all prequisites succeeded.
	StateEligible State = "Eligible"

	// StateClaimed indicates that a Worker is exclusively leasing and processing the Task until completion or lease expiry.
	StateClaimed State = "Claimed"

	// StateSucceeded denotes a permanently successful, complete Task. Dependent Pending Tasks may be unblocked.
	StateSucceeded State = "Succeeded"

	// StateFailed denotes a permanently aborted, unsuccessful Task. Failure cascades for all downstream Tasks.
	StateFailed State = "Failed"
)

var (
	ErrInvalidTransition = errors.New("invalid transition")
	ErrTerminalState     = errors.New("terminal state")
	ErrUnknownState      = errors.New("unknown state")
)

var validTransitions = map[State][]State{
	StatePending:  {StateEligible, StateFailed},
	StateEligible: {StateClaimed},
	StateClaimed:  {StateSucceeded, StateFailed, StateEligible},
}

var knownStates = map[State]bool{
	StatePending:   true,
	StateEligible:  true,
	StateClaimed:   true,
	StateSucceeded: true,
	StateFailed:    true,
}

// ValidateTransition verifies the	 legality of a State change.
func ValidateTransition(from, to State) error {
	if !knownStates[from] {
		return fmt.Errorf("invalid task state transition: unknown state %q: %w", from, ErrUnknownState)
	}
	if !knownStates[to] {
		return fmt.Errorf("invalid task state transition: unknown state %q: %w", to, ErrUnknownState)
	}

	if from == StateSucceeded || from == StateFailed {
		return fmt.Errorf("invalid task state transition from %q to %q: %q is a terminal state: %w", from, to, from, ErrTerminalState)
	}

	allowed, ok := validTransitions[from]
	if ok {
		if slices.Contains(allowed, to) {
			return nil
		}
	}
	return fmt.Errorf("invalid task state transition from %q to %q: transition not permitted: %w", from, to, ErrInvalidTransition)
}
