package main

import (
	"context"
	"errors"
	"flag"
	"testing"

	"cronos/internal/config"
	"cronos/internal/db"
)

func mockInitDB(_ context.Context, _ *config.Config) (*db.Pools, error) {
	return &db.Pools{}, nil
}

func TestRunAPI(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := run(ctx, []string{"--role=api"}, mockInitDB)
	if err != nil {
		t.Errorf("expected no error for valid role 'api', got %v", err)
	}
}

func TestRunWorker(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := run(ctx, []string{"--role=worker"}, mockInitDB)
	if err != nil {
		t.Errorf("expected no error for valid role 'worker', got %v", err)
	}
}

func TestSignalHandling(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := run(ctx, []string{"--role=api"}, mockInitDB)
	if err != nil {
		t.Errorf("expected no error on context cancellation, got %v", err)
	}
}

func TestInvalidRole(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	err := run(context.Background(), []string{}, mockInitDB)
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp for missing role, got %v", err)
	}

	err = run(context.Background(), []string{"--role=invalid"}, mockInitDB)
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp for invalid role, got %v", err)
	}

	err = run(context.Background(), []string{"--unknown=flag"}, mockInitDB)
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp for unknown flag, got %v", err)
	}
}
