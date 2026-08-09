//go:build integration

package db_test

import (
	"context"
	"os"
	"testing"
	"time"

	"cronos/internal/config"
	"cronos/internal/db"
)

func TestOpen_Integration(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL not set, skipping integration test")
	}

	cfg := &config.Config{
		DatabaseURL:    databaseURL,
		DBMaxOpenConns: 50,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pools, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open() failed: %v", err)
	}
	defer func() {
		if pools.Main != nil {
			_ = pools.Main.Close() // intentional discard
		}
		if pools.Heartbeat != nil {
			_ = pools.Heartbeat.Close() // intentional discard
		}
	}()

	if pools.Main == nil {
		t.Error("expected Main pool to be non-nil")
	} else if err := pools.Main.PingContext(ctx); err != nil {
		t.Errorf("Main pool ping failed: %v", err)
	}

	if pools.Heartbeat == nil {
		t.Error("expected Heartbeat pool to be non-nil")
	} else if err := pools.Heartbeat.PingContext(ctx); err != nil {
		t.Errorf("Heartbeat pool ping failed: %v", err)
	}
}

func TestPools_Close(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL not set, skipping integration test")
	}

	cfg := &config.Config{
		DatabaseURL:    databaseURL,
		DBMaxOpenConns: 50,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pools, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open() failed: %v", err)
	}

	if err := pools.Close(); err != nil {
		t.Errorf("Close() returned error: %v", err)
	}

	if err := pools.Main.PingContext(ctx); err == nil {
		t.Error("expected Main pool ping to fail after Close()")
	}

	if err := pools.Heartbeat.PingContext(ctx); err == nil {
		t.Error("expected Heartbeat pool ping to fail after Close()")
	}
}
