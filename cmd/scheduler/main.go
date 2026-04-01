// Package main is the scheduler process.
// It runs the retry scheduler and heartbeat monitor, gated behind
// leader election so only one instance is active at a time.
// Full implementation arrives in Phase 5 (leader election).
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/devanshwassista/queued/internal/config"
	"github.com/devanshwassista/queued/internal/queue"
	"github.com/devanshwassista/queued/internal/scheduler"
	"github.com/devanshwassista/queued/internal/store"
)

func main() {
	cfg := config.Load()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	s, err := store.New(cfg.PostgresDSN)
	if err != nil {
		log.Error("postgres", "error", err)
		os.Exit(1)
	}
	defer s.Close()

	q, err := queue.NewRedisQueue(cfg.RedisAddr)
	if err != nil {
		log.Error("redis", "error", err)
		os.Exit(1)
	}
	defer q.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Phase 3: run retry scheduler directly (no leader election yet).
	rs := scheduler.NewRetryScheduler(q, log)
	go rs.Run(ctx)

	log.Info("scheduler started")
	<-ctx.Done()
	log.Info("scheduler stopped")
}
