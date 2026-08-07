package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		}
		os.Exit(1)
	}
}

var errInvalidRole = errors.New("invalid or missing --role flag. Valid values: api, worker")

func run(ctx context.Context, args []string) error {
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

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	switch *role {
	case "api":
		return runAPI(ctx)
	case "worker":
		return runWorker(ctx)
	default:
		return errInvalidRole
	}
}

//nolint:unparam // stub function will return errors in the future
func runAPI(ctx context.Context) error {
	slog.Info("starting cronos", "role", "api")
	<-ctx.Done()
	slog.Info("received shutdown signal, exiting")
	return nil
}

//nolint:unparam // stub function will return errors in the future
func runWorker(ctx context.Context) error {
	slog.Info("starting cronos", "role", "worker")
	<-ctx.Done()
	slog.Info("received shutdown signal, exiting")
	return nil
}
