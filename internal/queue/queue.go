package queue

import (
	"context"
	"time"

	"github.com/devanshwassista/queued/internal/job"
)

// Queue is the contract between producers/workers and the underlying Redis
// data structures. Methods are added incrementally per phase; the Redis
// implementation satisfies all of them. Tests use a MockQueue.
type Queue interface {
	// Phase 1: basic enqueue / blocking dequeue
	Enqueue(ctx context.Context, j *job.Job) error
	Dequeue(ctx context.Context, timeout time.Duration) (*job.Job, error)

	// Phase 2: atomic claim (LMOVE pending → processing)
	Claim(ctx context.Context) (*job.Job, error)
	// AckDone removes a job from the processing fence once it is safely persisted.
	AckDone(ctx context.Context, j *job.Job) error

	// Phase 3: retry sorted set and dead-letter queue
	ScheduleRetry(ctx context.Context, j *job.Job, retryAt time.Time) error
	DueRetries(ctx context.Context) ([]*job.Job, error)
	MoveToDead(ctx context.Context, j *job.Job) error

	// Phase 4: worker heartbeats and registry
	SetHeartbeat(ctx context.Context, workerID string, ttl time.Duration) error
	RegisterWorker(ctx context.Context, workerID, metadata string) error
	DeregisterWorker(ctx context.Context, workerID string) error
	ListWorkers(ctx context.Context) (map[string]string, error)
	HeartbeatKey(workerID string) string

	// Phase 6: priority sorted set
	EnqueuePriority(ctx context.Context, j *job.Job) error
	ClaimHighestPriority(ctx context.Context) (*job.Job, error)

	// Depth returns the number of jobs currently in queue:pending.
	Depth(ctx context.Context) (int64, error)
}
