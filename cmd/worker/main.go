package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/devanshwassista/queued/internal/config"
	"github.com/devanshwassista/queued/internal/job"
	"github.com/devanshwassista/queued/internal/queue"
	"github.com/devanshwassista/queued/internal/store"
	"github.com/devanshwassista/queued/internal/worker"
)

func main() {
	cfg := config.Load()
	log := newLogger(cfg.LogLevel)

	s, err := store.New(cfg.PostgresDSN)
	if err != nil {
		log.Error("failed to connect to postgres", "error", err)
		os.Exit(1)
	}
	defer s.Close()

	q, err := queue.NewRedisQueue(cfg.RedisAddr)
	if err != nil {
		log.Error("failed to connect to redis", "error", err)
		os.Exit(1)
	}
	defer q.Close()

	// Register job type handlers here as the project grows.
	handlers := worker.HandlerMap{
		"echo": echoHandler,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool := worker.NewPool(cfg.WorkerCount, q, s, handlers, log)
	log.Info("worker pool starting", "count", cfg.WorkerCount)
	pool.Start(ctx)

	// Wait for shutdown signal, then drain in-flight jobs.
	<-ctx.Done()
	log.Info("shutdown signal received, draining workers...")
	pool.Wait()
	log.Info("all workers stopped cleanly")
}

// echoHandler is a sample handler that simply logs the payload.
// Replace or extend with real job type handlers.
func echoHandler(_ context.Context, j *job.Job) error {
	slog.Info("echo job", "job_id", j.ID, "payload", string(j.Payload))
	return nil
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	switch level {
	case "debug":
		l = slog.LevelDebug
	case "warn":
		l = slog.LevelWarn
	case "error":
		l = slog.LevelError
	default:
		l = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: l}))
}
