package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	// Register pgx driver for database/sql.
	_ "github.com/jackc/pgx/v5/stdlib"

	"cronos/internal/config"
)

// Fixed maximum allowed concurrent connections for the Heartbeat pool.
const HeartbeatMaxOpenConns = 5

// Holds: Main for general queries and Task pulling, Heartbeat for lease management.
// Separate pools prevent connection exhaustion under load from starving heartbeats/commits.
type Pools struct {
	Main      *sql.DB
	Heartbeat *sql.DB
}

// Instantiates, configures and validates a single connection pool.
func openPool(ctx context.Context, databaseURL string, maxOpenConns int) (*sql.DB, error) {
	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return nil, fmt.Errorf("sql open: %w", err)
	}
	db.SetMaxOpenConns(maxOpenConns)
	db.SetMaxIdleConns(maxOpenConns)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close() // intentional discard
		return nil, fmt.Errorf("ping failed: %w", err)
	}

	return db, nil
}

// Initializes and validates the dual pool infrastructure using the provided config.
func Open(ctx context.Context, cfg *config.Config) (*Pools, error) {
	mainDB, err := openPool(ctx, cfg.DatabaseURL, cfg.DBMaxOpenConns)
	if err != nil {
		return nil, fmt.Errorf("db: open main pool: %w", err)
	}

	heartbeatDB, err := openPool(ctx, cfg.DatabaseURL, HeartbeatMaxOpenConns)
	if err != nil {
		_ = mainDB.Close() // intentional discard
		return nil, fmt.Errorf("db: open heartbeat pool: %w", err)
	}

	return &Pools{
		Main:      mainDB,
		Heartbeat: heartbeatDB,
	}, nil
}

// Safely shuts down both pools, prefers aggregating resulting errors over short-circuiting.
func (p *Pools) Close() error {
	var errs []error
	if p.Main != nil {
		if err := p.Main.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if p.Heartbeat != nil {
		if err := p.Heartbeat.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}
