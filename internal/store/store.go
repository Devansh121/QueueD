package store

import (
	"context"
	"time"

	"github.com/devanshwassista/queued/internal/job"
)

// Store is the interface for persisting job state and history.
// The Postgres implementation is the only production implementation;
// tests use a simple in-memory mock.
type Store interface {
	// CreateJob inserts a new job record (status = pending).
	CreateJob(ctx context.Context, j *job.Job) error

	// GetJob retrieves a job by ID, including its current status.
	GetJob(ctx context.Context, id string) (*job.Job, error)

	// UpdateJobStatus updates only the status and updated_at fields.
	UpdateJobStatus(ctx context.Context, id string, status job.Status) error

	// UpdateJobFull writes all mutable fields (status, attempts, worker_id,
	// fail_reason, scheduled_at) in a single UPDATE.
	UpdateJobFull(ctx context.Context, j *job.Job) error

	// RecordAttempt appends one row to attempt_logs.
	RecordAttempt(ctx context.Context, log *job.AttemptLog) error

	// ListAttempts returns all attempt logs for a job, ordered by attempt ASC.
	ListAttempts(ctx context.Context, jobID string) ([]*job.AttemptLog, error)

	// ListStuckJobs returns jobs that have been in "processing" since before
	// the given time — used by the heartbeat monitor to find abandoned jobs.
	ListStuckJobs(ctx context.Context, before time.Time) ([]*job.Job, error)
}
