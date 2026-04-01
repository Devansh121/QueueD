package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/devanshwassista/queued/internal/queue"
)

// RetryScheduler polls the retry sorted set every interval and re-enqueues
// any jobs whose scheduled retry time has passed.
// It is designed to run as a single long-lived goroutine.
type RetryScheduler struct {
	queue    queue.Queue
	interval time.Duration
	logger   *slog.Logger
}

// NewRetryScheduler creates a RetryScheduler with a default 5-second poll interval.
func NewRetryScheduler(q queue.Queue, log *slog.Logger) *RetryScheduler {
	return &RetryScheduler{queue: q, interval: 5 * time.Second, logger: log}
}

// Run starts the polling loop. It exits when ctx is cancelled.
func (rs *RetryScheduler) Run(ctx context.Context) {
	rs.logger.Info("retry scheduler started", "interval", rs.interval)
	ticker := time.NewTicker(rs.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			rs.logger.Info("retry scheduler stopped")
			return
		case <-ticker.C:
			rs.tick(ctx)
		}
	}
}

func (rs *RetryScheduler) tick(ctx context.Context) {
	jobs, err := rs.queue.DueRetries(ctx)
	if err != nil {
		rs.logger.Error("DueRetries failed", "error", err)
		return
	}
	for _, j := range jobs {
		if err := rs.queue.Enqueue(ctx, j); err != nil {
			rs.logger.Error("re-enqueue failed", "job_id", j.ID, "error", err)
			continue
		}
		rs.logger.Info("job re-enqueued from retry set", "job_id", j.ID, "attempt", j.Attempts)
	}
}
