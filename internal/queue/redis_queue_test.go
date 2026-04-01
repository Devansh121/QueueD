//go:build integration

package queue_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/devanshwassista/queued/internal/job"
	"github.com/devanshwassista/queued/internal/queue"
)

func newQueue(t *testing.T) *queue.RedisQueue {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	q, err := queue.NewRedisQueue(addr)
	if err != nil {
		t.Fatalf("NewRedisQueue: %v", err)
	}
	t.Cleanup(func() { q.Close() })
	return q
}

func newJob(t *testing.T) *job.Job {
	t.Helper()
	payload, _ := json.Marshal(map[string]string{"test": "yes"})
	return &job.Job{
		ID:         uuid.New().String(),
		Type:       "test",
		Payload:    payload,
		Status:     job.StatusPending,
		MaxRetries: 3,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}
}

func TestEnqueueDequeue(t *testing.T) {
	q := newQueue(t)
	ctx := context.Background()
	j := newJob(t)

	if err := q.Enqueue(ctx, j); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	got, err := q.Dequeue(ctx, 2*time.Second)
	if err != nil {
		t.Fatalf("Dequeue: %v", err)
	}
	if got == nil {
		t.Fatal("expected a job, got nil")
	}
	if got.ID != j.ID {
		t.Errorf("id mismatch: got %q, want %q", got.ID, j.ID)
	}
}

func TestDequeueTimeout(t *testing.T) {
	q := newQueue(t)
	ctx := context.Background()

	got, err := q.Dequeue(ctx, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != nil {
		t.Errorf("expected nil on empty queue, got %+v", got)
	}
}

func TestClaimMovesToProcessing(t *testing.T) {
	q := newQueue(t)
	ctx := context.Background()
	j := newJob(t)

	if err := q.Enqueue(ctx, j); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	got, err := q.Claim(ctx)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if got == nil {
		t.Fatal("expected job from Claim, got nil")
	}
	if got.ID != j.ID {
		t.Errorf("id mismatch: got %q, want %q", got.ID, j.ID)
	}

	// pending list should now be empty
	depth, err := q.Depth(ctx)
	if err != nil {
		t.Fatalf("Depth: %v", err)
	}
	if depth != 0 {
		t.Errorf("expected depth 0 after claim, got %d", depth)
	}
}

func TestScheduleRetryAndDueRetries(t *testing.T) {
	q := newQueue(t)
	ctx := context.Background()
	j := newJob(t)

	retryAt := time.Now().Add(-1 * time.Second) // already due
	if err := q.ScheduleRetry(ctx, j, retryAt); err != nil {
		t.Fatalf("ScheduleRetry: %v", err)
	}

	due, err := q.DueRetries(ctx)
	if err != nil {
		t.Fatalf("DueRetries: %v", err)
	}
	found := false
	for _, dj := range due {
		if dj.ID == j.ID {
			found = true
		}
	}
	if !found {
		t.Error("expected job in due retries")
	}
}

func TestPriorityQueue(t *testing.T) {
	q := newQueue(t)
	ctx := context.Background()

	low := newJob(t)
	low.Priority = 1
	high := newJob(t)
	high.Priority = 10

	if err := q.EnqueuePriority(ctx, low); err != nil {
		t.Fatalf("EnqueuePriority low: %v", err)
	}
	if err := q.EnqueuePriority(ctx, high); err != nil {
		t.Fatalf("EnqueuePriority high: %v", err)
	}

	got, err := q.ClaimHighestPriority(ctx)
	if err != nil {
		t.Fatalf("ClaimHighestPriority: %v", err)
	}
	if got == nil {
		t.Fatal("expected a job")
	}
	if got.ID != high.ID {
		t.Errorf("expected high-priority job first, got id=%q", got.ID)
	}
}
