package worker

import (
	"context"
	"log/slog"
	"math"
	"time"

	"github.com/devanshwassista/queued/internal/job"
	"github.com/devanshwassista/queued/internal/queue"
	"github.com/devanshwassista/queued/internal/store"
)

// HandlerFunc is the signature every job type handler must implement.
// Return a non-nil error to signal failure; the worker will apply retry logic.
type HandlerFunc func(ctx context.Context, j *job.Job) error

// HandlerMap maps job types to their processing functions.
type HandlerMap map[string]HandlerFunc

// Worker is a single processing unit. Multiple Workers run concurrently
// inside a Pool, each competing for jobs via atomic Claim.
type Worker struct {
	id       string
	queue    queue.Queue
	store    store.Store
	handlers HandlerMap
	logger   *slog.Logger
}

// New creates a Worker with the given dependencies.
func New(id string, q queue.Queue, s store.Store, h HandlerMap, log *slog.Logger) *Worker {
	return &Worker{id: id, queue: q, store: s, handlers: h, logger: log}
}

// Run polls the queue and processes jobs until ctx is cancelled.
// Each iteration attempts to claim one job; if the queue is empty it
// yields for a short interval to avoid busy-spinning.
func (w *Worker) Run(ctx context.Context) {
	w.logger.Info("worker started", "worker_id", w.id)
	for {
		select {
		case <-ctx.Done():
			w.logger.Info("worker stopping", "worker_id", w.id)
			return
		default:
		}

		j, err := w.queue.Claim(ctx)
		if err != nil {
			w.logger.Error("claim failed", "worker_id", w.id, "error", err)
			sleep(ctx, 500*time.Millisecond)
			continue
		}
		if j == nil {
			// Queue is empty — yield briefly before polling again.
			sleep(ctx, 500*time.Millisecond)
			continue
		}

		w.process(ctx, j)
	}
}

// process executes the handler for a single job and manages its lifecycle:
//
//  1. Mark processing in Postgres
//  2. Run the handler
//  3. On success: mark done, ack from processing fence
//  4. On failure: record attempt, apply retry/dead-letter logic
func (w *Worker) process(ctx context.Context, j *job.Job) {
	log := w.logger.With("job_id", j.ID, "job_type", j.Type, "worker_id", w.id)

	j.WorkerID = w.id
	j.Status = job.StatusProcessing
	if err := w.store.UpdateJobFull(ctx, j); err != nil {
		log.Error("failed to mark job processing", "error", err)
	}

	startedAt := time.Now()
	handler, ok := w.handlers[j.Type]
	var handlerErr error
	if !ok {
		handlerErr = &unknownTypeError{jobType: j.Type}
		log.Warn("no handler registered for job type")
	} else {
		handlerErr = handler(ctx, j)
	}
	finishedAt := time.Now()

	if handlerErr == nil {
		w.onSuccess(ctx, j, log)
		return
	}

	log.Warn("job failed", "error", handlerErr, "attempt", j.Attempts+1)
	w.onFailure(ctx, j, handlerErr, startedAt, finishedAt, log)
}

func (w *Worker) onSuccess(ctx context.Context, j *job.Job, log *slog.Logger) {
	j.Status = job.StatusDone
	if err := w.store.UpdateJobStatus(ctx, j.ID, job.StatusDone); err != nil {
		log.Error("failed to mark job done", "error", err)
		return
	}
	// Remove from processing fence only after DB write succeeds.
	if err := w.queue.AckDone(ctx, j); err != nil {
		log.Error("ackdone failed", "error", err)
	}
	log.Info("job done")
}

func (w *Worker) onFailure(
	ctx context.Context,
	j *job.Job,
	handlerErr error,
	startedAt, finishedAt time.Time,
	log *slog.Logger,
) {
	j.Attempts++
	j.FailReason = handlerErr.Error()

	attemptLog := &job.AttemptLog{
		JobID:      j.ID,
		Attempt:    j.Attempts,
		WorkerID:   w.id,
		StartedAt:  startedAt,
		FinishedAt: finishedAt,
		Error:      handlerErr.Error(),
	}
	if err := w.store.RecordAttempt(ctx, attemptLog); err != nil {
		log.Error("failed to record attempt", "error", err)
	}

	if j.Attempts >= j.MaxRetries {
		w.killJob(ctx, j, log)
		return
	}

	w.scheduleRetry(ctx, j, log)
}

func (w *Worker) scheduleRetry(ctx context.Context, j *job.Job, log *slog.Logger) {
	// Exponential backoff: 2^attempt seconds, capped at 10 minutes.
	backoff := time.Duration(math.Pow(2, float64(j.Attempts))) * time.Second
	if backoff > 10*time.Minute {
		backoff = 10 * time.Minute
	}
	retryAt := time.Now().Add(backoff)
	j.Status = job.StatusFailed
	t := retryAt
	j.ScheduledAt = &t

	if err := w.store.UpdateJobFull(ctx, j); err != nil {
		log.Error("failed to update job for retry", "error", err)
	}
	if err := w.queue.ScheduleRetry(ctx, j, retryAt); err != nil {
		log.Error("failed to schedule retry", "error", err)
	}
	// Remove from processing fence — the retry scheduler will re-enqueue.
	if err := w.queue.AckDone(ctx, j); err != nil {
		log.Error("ackdone after retry schedule failed", "error", err)
	}
	log.Info("job scheduled for retry", "retry_at", retryAt, "attempt", j.Attempts)
}

func (w *Worker) killJob(ctx context.Context, j *job.Job, log *slog.Logger) {
	j.Status = job.StatusDead
	if err := w.store.UpdateJobFull(ctx, j); err != nil {
		log.Error("failed to mark job dead", "error", err)
	}
	if err := w.queue.MoveToDead(ctx, j); err != nil {
		log.Error("failed to move job to dead-letter queue", "error", err)
	}
	// Remove from processing fence.
	if err := w.queue.AckDone(ctx, j); err != nil {
		log.Error("ackdone after dead failed", "error", err)
	}
	log.Warn("job moved to dead-letter queue", "attempts", j.Attempts)
}

// sleep blocks for d or until ctx is cancelled.
func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

type unknownTypeError struct{ jobType string }

func (e *unknownTypeError) Error() string {
	return "no handler for job type: " + e.jobType
}
