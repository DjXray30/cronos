package main

import (
	"context"
	"errors"
	"flag"
	"testing"
)

func TestRunAPI(t *testing.T) {
	// API role should run successfully
	ctx, cancel := context.WithCancel(context.Background())
	// cancel immediately so the blocking runAPI exits
	cancel()
	err := run(ctx, []string{"--role=api"})
	if err != nil {
		t.Errorf("expected no error for valid role 'api', got %v", err)
	}
}

func TestRunWorker(t *testing.T) {
	// Worker role should run successfully
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := run(ctx, []string{"--role=worker"})
	if err != nil {
		t.Errorf("expected no error for valid role 'worker', got %v", err)
	}
}

func TestSignalHandling(t *testing.T) {
	// A cancelled context mimics a signal trap, which unblocks the role stub
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := run(ctx, []string{"--role=api"})
	if err != nil {
		t.Errorf("expected no error on context cancellation, got %v", err)
	}
}

func TestInvalidRole(t *testing.T) {
	// We want to suppress output to avoid cluttering test logs
	// But run() writes to os.Stderr natively through log/slog and flag
	// For now, just test the error return
	err := run(context.Background(), []string{})
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp for missing role, got %v", err)
	}

	err = run(context.Background(), []string{"--role=invalid"})
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp for invalid role, got %v", err)
	}

	err = run(context.Background(), []string{"--unknown=flag"})
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp for unknown flag, got %v", err)
	}
}
