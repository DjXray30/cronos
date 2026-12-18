package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/trace"

	"cronos/internal/api"
	"cronos/internal/config"
	"cronos/internal/db"
	"cronos/internal/logging"
	"cronos/internal/tracing"
	"cronos/internal/worker"
	"cronos/internal/workflow"
)

// main runs cronos as the API server or the worker, as --role selects, and exits 1 on error.
// The block below is the general information for the generated contract in api/. @version is the
// contract version of the /api/v1 routes, not a release number, and every @Router path is
// relative to @BasePath.
//
//	@title			Cronos API
//	@version		1.0
//	@description	Submits Workflows of dependent Tasks and reports their Workflow Status and Task States. The API has no authentication.
//	@BasePath		/api/v1
//	@accept			json
//	@produce		json
func main() {
	if err := run(context.Background(), os.Args[1:], db.Open); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		}
		os.Exit(1)
	}
}

var errInvalidRole = errors.New("invalid or missing --role flag. Valid values: api, worker")

// startTracing is tracing.Start, held in a variable so tests can force the "tracing init:" error.
// No configuration that passes config.Load makes tracing.Start fail.
var startTracing = tracing.Start

func run(ctx context.Context, args []string, initDB func(context.Context, *config.Config) (*db.Pools, error)) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	fs := flag.NewFlagSet("cronos", flag.ContinueOnError)
	role := fs.String("role", "", "operational role: api or worker")

	if err := fs.Parse(args); err != nil {
		return flag.ErrHelp
	}

	if *role != "api" && *role != "worker" {
		err := errInvalidRole
		fmt.Fprintf(fs.Output(), "Error: %v\n", err)
		fs.Usage()
		return flag.ErrHelp
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("config load: %w", err)
	}

	// Install the configured logger as the default before tracing or either role starts: tracing's
	// shutdown warning and every component log through slog.Default, so nothing logs unconfigured.
	logger, err := logging.New(os.Stdout, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		return fmt.Errorf("logger init: %w", err)
	}
	slog.SetDefault(logger)

	// Start tracing before the Datastore so its deferred Shutdown runs last, after the role's drain
	// and pools.Close. The flush then covers a failed Datastore startup and every drained span.
	provider, err := startTracing(ctx, tracing.Settings{
		Endpoint:    cfg.OTELExporterOTLPEndpoint,
		ServiceName: cfg.OTELServiceName,
		Role:        *role,
	})
	if err != nil {
		return fmt.Errorf("tracing init: %w", err)
	}
	defer provider.Shutdown(context.WithoutCancel(ctx))

	pools, err := initDB(ctx, cfg)
	if err != nil {
		return fmt.Errorf("db init: %w", err)
	}
	defer func() {
		_ = pools.Close() // intentional discard
	}()

	switch *role {
	case "api":
		return runAPI(ctx, cfg, pools, provider.Tracer())
	case "worker":
		return runWorker(ctx, cfg, pools, provider.Tracer())
	default:
		return errInvalidRole
	}
}

func runAPI(ctx context.Context, cfg *config.Config, pools *db.Pools, tracer trace.Tracer) error {
	addr := net.JoinHostPort(cfg.APIHost, strconv.Itoa(cfg.APIPort))
	shutdownTimeout := time.Duration(cfg.ShutdownTimeoutSeconds) * time.Second

	srv := api.NewServer(addr, shutdownTimeout, slog.Default(), tracer)
	srv.Handle(api.HealthRoute, api.NewHealthHandler(pools.Main, slog.Default()))
	srv.Handle(api.SubmitWorkflowRoute, api.NewWorkflowHandler(api.TraceSubmissions(workflow.NewService(pools.Main), tracer), slog.Default()))
	srv.Handle(api.GetWorkflowRoute, api.NewGetWorkflowHandler(workflow.Store{}, pools.Main, slog.Default()))

	slog.Info("starting cronos", "role", "api")
	if err := srv.Run(ctx); err != nil {
		return fmt.Errorf("api server: %w", err)
	}

	slog.Info("received shutdown signal, exiting")
	return nil
}

// runWorker initialises a Worker Daemon with the loaded config and pools and runs it until ctx is
// cancelled. "starting cronos" is logged only after Init succeeds, and the shutdown line only when
// Run returns nil. An Init failure or an expired drain bound is returned wrapped, so the process
// exits non-zero. Do not wrap Run in a timeout: the daemon already applies SHUTDOWN_TIMEOUT_SECONDS.
// The pools stay open until run's deferred Close.
func runWorker(ctx context.Context, cfg *config.Config, pools *db.Pools, tracer trace.Tracer) error {
	daemon := worker.New()
	if err := daemon.Init(cfg, pools, slog.Default(), tracer); err != nil {
		return fmt.Errorf("worker init: %w", err)
	}

	slog.Info("starting cronos", "role", "worker")
	if err := daemon.Run(ctx); err != nil {
		return fmt.Errorf("worker daemon: %w", err)
	}

	slog.Info("received shutdown signal, exiting")
	return nil
}
