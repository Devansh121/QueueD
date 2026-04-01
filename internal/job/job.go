package job

import (
	"encoding/json"
	"errors"
	"time"
)

// Status represents the lifecycle state of a job.
type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusDone       Status = "done"
	StatusFailed     Status = "failed"
	StatusDead       Status = "dead" // exhausted all retries
)

// Job is the canonical job representation used across all packages.
// Payload is stored as raw JSON so the queue layer stays polymorphic —
// each handler decodes it into its own struct based on Type.
type Job struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Status      Status          `json:"status"`
	Priority    int             `json:"priority"`   // higher = more urgent (Phase 6)
	Attempts    int             `json:"attempts"`
	MaxRetries  int             `json:"max_retries"`
	WorkerID    string          `json:"worker_id,omitempty"` // set at claim time (Phase 4)
	FailReason  string          `json:"fail_reason,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	ScheduledAt *time.Time      `json:"scheduled_at,omitempty"` // retry backoff target (Phase 3)
}

// AttemptLog records the outcome of a single processing attempt.
// Stored in Postgres; one row per attempt per job.
type AttemptLog struct {
	JobID      string    `json:"job_id"`
	Attempt    int       `json:"attempt"`
	WorkerID   string    `json:"worker_id"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	Error      string    `json:"error,omitempty"`
}

// Validate checks that a job has the required fields set before enqueueing.
func Validate(j *Job) error {
	if j.ID == "" {
		return errors.New("job.id is required")
	}
	if j.Type == "" {
		return errors.New("job.type is required")
	}
	if len(j.Payload) == 0 {
		return errors.New("job.payload is required")
	}
	return nil
}
