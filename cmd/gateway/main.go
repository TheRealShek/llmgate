package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

// main runs the gateway or key command until it finishes or receives a shutdown signal.
func main() {
	// Keep logs on stderr so key-create can write its result to stdout.
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))

	// Let the active command finish its cleanup before exiting.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	err := run(ctx)

	stop()

	if err != nil {
		slog.Error("gateway failed", "error", err)
		os.Exit(1)
	}
}
