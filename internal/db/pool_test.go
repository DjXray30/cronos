package db_test

import (
	"context"
	"testing"
	"time"

	"cronos/internal/config"
	"cronos/internal/db"
)

func TestOpen_UnreachableDatabase(t *testing.T) {
	cfg := &config.Config{
		DatabaseURL:    "postgres://bad:bad@nonexistent-host:5432/nodb",
		DBMaxOpenConns: 50,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	pools, err := db.Open(ctx, cfg)
	if err == nil {
		if pools != nil {
			if pools.Main != nil {
				_ = pools.Main.Close() // intentional discard
			}
			if pools.Heartbeat != nil {
				_ = pools.Heartbeat.Close() // intentional discard
			}
		}
		t.Fatal("expected Open() to fail with unreachable database")
	}

	if pools != nil {
		t.Error("expected pools to be nil on error")
	}
}
