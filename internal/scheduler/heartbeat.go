package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/devanshwassista/queued/internal/job"
	"github.com/devanshwassista/queued/internal/queue"
	"github.com/devanshwassista/queued/internal/store"
)

// HeartbeatMonitor detects dead workers by checking whether their heartbeat
// keys have expired, then reclaims any jobs stuck in the processing fence.
// It runs as a single goroutine and should be gated behind leader election
// (Phase 5) so that only one instance runs at a time across the cluster.
type HeartbeatMonitor struct {
	queue    queue.Queue
	store    store.Store
	interval time.Duration
	stuckAge time.Duration // how old a processing job must be to be reclaimed
	logger   *slog.Logger
}

// NewHeartbeatMonitor creates a monitor with sensible defaults.
func NewHeartbeatMonitor(q queue.Queue, s store.Store, log *slog.Logger) *HeartbeatMonitor {
	return &HeartbeatMonitor{
		queue:    q,
		store:    s,
		interval: 15 * time.Second,
		stuckAge: 30 * time.Second,
		logger:   log,
	}
}

// Run starts the monitoring loop. It exits when ctx is cancelled.
func (hm *HeartbeatMonitor) Run(ctx context.Context) {
	hm.logger.Info("heartbeat monitor started",
		"interval", hm.interval, "stuck_age", hm.stuckAge)
	ticker := time.NewTicker(hm.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			hm.logger.Info("heartbeat monitor stopped")
			return
		case <-ticker.C:
			hm.tick(ctx)
		}
	}
}

func (hm *HeartbeatMonitor) tick(ctx context.Context) {
	stuckBefore := time.Now().Add(-hm.stuckAge)
	stuck, err := hm.store.ListStuckJobs(ctx, stuckBefore)
	if err != nil {
		hm.logger.Error("ListStuckJobs failed", "error", err)
		return
	}
	for _, j := range stuck {
		hm.reclaim(ctx, j)
	}
}

// reclaim moves a stuck job back to pending so it can be retried.
func (hm *HeartbeatMonitor) reclaim(ctx context.Context, j *job.Job) {
	log := hm.logger.With("job_id", j.ID, "worker_id", j.WorkerID)

	j.Status = job.StatusPending
	j.WorkerID = ""
	if err := hm.store.UpdateJobFull(ctx, j); err != nil {
		log.Error("failed to reset stuck job status", "error", err)
		return
	}
	if err := hm.queue.Enqueue(ctx, j); err != nil {
		log.Error("failed to re-enqueue stuck job", "error", err)
		return
	}
	log.Warn("stuck job reclaimed and re-enqueued")
}
