//go:build integration

package worker_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/devanshwassista/queued/internal/job"
	"github.com/devanshwassista/queued/internal/queue"
	"github.com/devanshwassista/queued/internal/store"
	"github.com/devanshwassista/queued/internal/worker"
)

// TestPool_NoDuplicateProcessing is the core Phase 2 correctness test.
//
// It enqueues N jobs, starts a pool of W workers, and verifies:
//   - Every job is processed exactly once (no double-processing)
//   - No jobs are lost (all N end up done in Postgres)
//
// This works because workers use LMOVE (atomic claim) rather than BRPOP.
// Two workers cannot claim the same job — the first LMOVE wins and moves
// the job to queue:processing; subsequent LMOVEs see an empty pending list
// for that item.
func TestPool_NoDuplicateProcessing(t *testing.T) {
	const (
		numJobs    = 200
		numWorkers = 8
		timeout    = 30 * time.Second
	)

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	postgresDSN := os.Getenv("POSTGRES_DSN")
	if postgresDSN == "" {
		postgresDSN = "postgres://queued:queued@localhost:5432/queued?sslmode=disable"
	}

	q, err := queue.NewRedisQueue(redisAddr)
	if err != nil {
		t.Fatalf("redis: %v", err)
	}
	defer q.Close()

	s, err := store.New(postgresDSN)
	if err != nil {
		t.Fatalf("postgres: %v", err)
	}
	defer s.Close()

	ctx := context.Background()

	// Track which job IDs have been processed and how many times.
	var (
		mu         sync.Mutex
		processMap = make(map[string]int, numJobs) // jobID → process count
	)
	var processed atomic.Int64

	handlers := worker.HandlerMap{
		"test": func(_ context.Context, j *job.Job) error {
			mu.Lock()
			processMap[j.ID]++
			mu.Unlock()
			processed.Add(1)
			return nil
		},
	}

	// Enqueue all jobs.
	jobIDs := make([]string, numJobs)
	for i := range jobIDs {
		j := makeIntegrationJob(fmt.Sprintf("job-%d", i))
		jobIDs[i] = j.ID
		if err := s.CreateJob(ctx, j); err != nil {
			t.Fatalf("CreateJob: %v", err)
		}
		if err := q.Enqueue(ctx, j); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}

	// Start the worker pool.
	poolCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	pool := worker.NewPool(numWorkers, q, s, handlers, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	pool.Start(poolCtx)

	// Wait until all jobs are processed or timeout.
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if processed.Load() >= int64(numJobs) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	pool.Wait()

	// Verify results.
	if int(processed.Load()) != numJobs {
		t.Errorf("processed %d jobs, want %d", processed.Load(), numJobs)
	}

	mu.Lock()
	defer mu.Unlock()

	duplicates := 0
	for id, count := range processMap {
		if count > 1 {
			t.Errorf("job %s processed %d times (want 1)", id, count)
			duplicates++
		}
	}
	if duplicates > 0 {
		t.Errorf("%d jobs were processed more than once — LMOVE atomicity violated", duplicates)
	}

	// Verify Postgres reflects done status for all jobs.
	for _, id := range jobIDs {
		j, err := s.GetJob(ctx, id)
		if err != nil {
			t.Errorf("GetJob %s: %v", id, err)
			continue
		}
		if j.Status != job.StatusDone {
			t.Errorf("job %s: expected done, got %s", id, j.Status)
		}
	}
}

// TestPool_GracefulShutdown verifies that a worker finishes its current job
// before exiting when the context is cancelled.
func TestPool_GracefulShutdown(t *testing.T) {
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	postgresDSN := os.Getenv("POSTGRES_DSN")
	if postgresDSN == "" {
		postgresDSN = "postgres://queued:queued@localhost:5432/queued?sslmode=disable"
	}

	q, err := queue.NewRedisQueue(redisAddr)
	if err != nil {
		t.Fatalf("redis: %v", err)
	}
	defer q.Close()

	s, err := store.New(postgresDSN)
	if err != nil {
		t.Fatalf("postgres: %v", err)
	}
	defer s.Close()

	ctx := context.Background()

	started := make(chan struct{})
	finished := make(chan struct{})

	handlers := worker.HandlerMap{
		"slow": func(hCtx context.Context, j *job.Job) error {
			close(started)
			// Simulate a job that takes some time — should complete despite shutdown.
			select {
			case <-time.After(500 * time.Millisecond):
				close(finished)
			case <-hCtx.Done():
				// The handler should not be interrupted mid-job.
				t.Error("handler context was cancelled before job could finish")
			}
			return nil
		},
	}

	j := makeIntegrationJob("shutdown-test")
	j.Type = "slow"
	if err := s.CreateJob(ctx, j); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	if err := q.Enqueue(ctx, j); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	poolCtx, cancel := context.WithCancel(ctx)
	pool := worker.NewPool(1, q, s, handlers, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	pool.Start(poolCtx)

	// Wait for the job to start, then cancel.
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("job never started")
	}
	cancel()

	// Pool.Wait() should block until the in-flight job completes.
	done := make(chan struct{})
	go func() {
		pool.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("pool did not drain within timeout")
	}

	select {
	case <-finished:
	default:
		t.Error("job was interrupted before finishing — graceful shutdown failed")
	}
}

func makeIntegrationJob(id string) *job.Job {
	now := time.Now().UTC()
	return &job.Job{
		ID:         uuid.New().String() + "-" + id,
		Type:       "test",
		Payload:    []byte(`{"k":"v"}`),
		Status:     job.StatusPending,
		MaxRetries: 3,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
}
