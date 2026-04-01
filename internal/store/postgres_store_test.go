//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/devanshwassista/queued/internal/job"
	"github.com/devanshwassista/queued/internal/store"
)

func newStore(t *testing.T) *store.PostgresStore {
	t.Helper()
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://queued:queued@localhost:5432/queued?sslmode=disable"
	}
	s, err := store.New(dsn)
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func newJob(t *testing.T) *job.Job {
	t.Helper()
	payload, _ := json.Marshal(map[string]string{"msg": "hello"})
	now := time.Now().UTC().Truncate(time.Millisecond)
	return &job.Job{
		ID:         uuid.New().String(),
		Type:       "test",
		Payload:    payload,
		Status:     job.StatusPending,
		MaxRetries: 3,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
}

func TestCreateAndGetJob(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	j := newJob(t)
	if err := s.CreateJob(ctx, j); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	got, err := s.GetJob(ctx, j.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.ID != j.ID {
		t.Errorf("id mismatch: got %q, want %q", got.ID, j.ID)
	}
	if got.Status != job.StatusPending {
		t.Errorf("status mismatch: got %q, want pending", got.Status)
	}
}

func TestUpdateJobStatus(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	j := newJob(t)
	if err := s.CreateJob(ctx, j); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	if err := s.UpdateJobStatus(ctx, j.ID, job.StatusDone); err != nil {
		t.Fatalf("UpdateJobStatus: %v", err)
	}
	got, err := s.GetJob(ctx, j.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.Status != job.StatusDone {
		t.Errorf("expected done, got %q", got.Status)
	}
}

func TestRecordAndListAttempts(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	j := newJob(t)
	if err := s.CreateJob(ctx, j); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	log := &job.AttemptLog{
		JobID:      j.ID,
		Attempt:    1,
		WorkerID:   "worker-abc",
		StartedAt:  time.Now().UTC(),
		FinishedAt: time.Now().UTC(),
		Error:      "something failed",
	}
	if err := s.RecordAttempt(ctx, log); err != nil {
		t.Fatalf("RecordAttempt: %v", err)
	}

	logs, err := s.ListAttempts(ctx, j.ID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("expected 1 attempt log, got %d", len(logs))
	}
	if logs[0].Error != "something failed" {
		t.Errorf("unexpected error field: %q", logs[0].Error)
	}
}

func TestListStuckJobs(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	j := newJob(t)
	j.Status = job.StatusProcessing
	if err := s.CreateJob(ctx, j); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	// Jobs updated "just now" should not appear as stuck
	stuck, err := s.ListStuckJobs(ctx, time.Now().Add(-1*time.Minute))
	if err != nil {
		t.Fatalf("ListStuckJobs: %v", err)
	}
	for _, sj := range stuck {
		if sj.ID == j.ID {
			t.Error("fresh processing job should not appear as stuck")
		}
	}

	// Jobs older than "now + 1 second" should appear
	stuck, err = s.ListStuckJobs(ctx, time.Now().Add(1*time.Second))
	if err != nil {
		t.Fatalf("ListStuckJobs: %v", err)
	}
	found := false
	for _, sj := range stuck {
		if sj.ID == j.ID {
			found = true
		}
	}
	if !found {
		t.Error("processing job should appear as stuck when threshold is in the future")
	}
}
