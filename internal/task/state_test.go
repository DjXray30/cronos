package task

import (
	"errors"
	"testing"
)

func TestValidateTransition_ValidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"Pending_→_Eligible", StatePending, StateEligible},
		{"Pending_→_Failed", StatePending, StateFailed},
		{"Eligible_→_Claimed", StateEligible, StateClaimed},
		{"Claimed_→_Succeeded", StateClaimed, StateSucceeded},
		{"Claimed_→_Failed", StateClaimed, StateFailed},
		{"Claimed_→_Eligible", StateClaimed, StateEligible},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateTransition(tt.from, tt.to)
			if err != nil {
				t.Errorf("ValidateTransition(%q, %q) returned error: %v, want nil", tt.from, tt.to, err)
			}
		})
	}
}

func TestValidateTransition_InvalidTransitions(t *testing.T) {
	tests := []struct {
		name        string
		from        State
		to          State
		expectedErr error
	}{
		// Unknown state
		{"Unknown_From", "Unknown", StateEligible, ErrUnknownState},
		{"Unknown_To", StatePending, "Unknown", ErrUnknownState},

		// Terminal states
		{"Terminal_Succeeded_Escape", StateSucceeded, StatePending, ErrTerminalState},
		{"Terminal_Failed_Escape", StateFailed, StatePending, ErrTerminalState},

		// Invalid transitions
		{"Pending_→_Claimed", StatePending, StateClaimed, ErrInvalidTransition},
		{"Pending_→_Succeeded", StatePending, StateSucceeded, ErrInvalidTransition},
		{"Eligible_→_Pending", StateEligible, StatePending, ErrInvalidTransition},
		{"Eligible_→_Succeeded", StateEligible, StateSucceeded, ErrInvalidTransition},
		{"Eligible_→_Failed", StateEligible, StateFailed, ErrInvalidTransition},
		{"Claimed_→_Pending", StateClaimed, StatePending, ErrInvalidTransition},
		{"Succeeded_→_Failed", StateSucceeded, StateFailed, ErrTerminalState},
		{"Failed_→_Succeeded", StateFailed, StateSucceeded, ErrTerminalState},

		// Self transitions
		{"Self_Pending", StatePending, StatePending, ErrInvalidTransition},
		{"Self_Eligible", StateEligible, StateEligible, ErrInvalidTransition},
		{"Self_Claimed", StateClaimed, StateClaimed, ErrInvalidTransition},
		{"Self_Succeeded", StateSucceeded, StateSucceeded, ErrTerminalState},
		{"Self_Failed", StateFailed, StateFailed, ErrTerminalState},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateTransition(tt.from, tt.to)
			if !errors.Is(err, tt.expectedErr) {
				t.Errorf("ValidateTransition(%q, %q) returned error: %v, want error wrapping %v", tt.from, tt.to, err, tt.expectedErr)
			}
		})
	}
}
