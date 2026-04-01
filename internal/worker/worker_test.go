package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/devanshwassista/queued/internal/job"
	"github.com/devanshwassista/queued/internal/worker"
)

// --- Mock Queue ---

type mockQueue struct {
	mu   sync.Mutex
	jobs []*job.Job
	dead []*job.Job
	acks []string
}

func (m *mockQueue) Enqueue(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs = append(m.jobs, j)
	return nil
}
func (m *mockQueue) Dequeue(_ context.Context, _ time.Duration) (*job.Job, error) {
	return m.Claim(context.Background())
}
func (m *mockQueue) Claim(_ context.Context) (*job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.jobs) == 0 {
		return nil, nil
	}
	j := m.jobs[len(m.jobs)-1]
	m.jobs = m.jobs[:len(m.jobs)-1]
	return j, nil
}
func (m *mockQueue) AckDone(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acks = append(m.acks, j.ID)
	return nil
}
func (m *mockQueue) ScheduleRetry(_ context.Context, j *job.Job, _ time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs = append(m.jobs, j) // simplification for tests
	return nil
}
func (m *mockQueue) DueRetries(_ context.Context) ([]*job.Job, error) { return nil, nil }
func (m *mockQueue) MoveToDead(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dead = append(m.dead, j)
	return nil
}
func (m *mockQueue) SetHeartbeat(_ context.Context, _ string, _ time.Duration) error { return nil }
func (m *mockQueue) RegisterWorker(_ context.Context, _, _ string) error              { return nil }
func (m *mockQueue) DeregisterWorker(_ context.Context, _ string) error               { return nil }
func (m *mockQueue) ListWorkers(_ context.Context) (map[string]string, error)         { return nil, nil }
func (m *mockQueue) HeartbeatKey(workerID string) string                              { return workerID }
func (m *mockQueue) EnqueuePriority(_ context.Context, j *job.Job) error {
	return m.Enqueue(context.Background(), j)
}
func (m *mockQueue) ClaimHighestPriority(ctx context.Context) (*job.Job, error) {
	return m.Claim(ctx)
}
func (m *mockQueue) Depth(_ context.Context) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return int64(len(m.jobs)), nil
}

// --- Mock Store ---

type mockStore struct {
	mu       sync.Mutex
	jobs     map[string]*job.Job
	attempts []*job.AttemptLog
}

func newMockStore() *mockStore {
	return &mockStore{jobs: make(map[string]*job.Job)}
}

func (m *mockStore) CreateJob(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs[j.ID] = j
	return nil
}
func (m *mockStore) GetJob(_ context.Context, id string) (*job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return nil, errors.New("not found")
	}
	return j, nil
}
func (m *mockStore) UpdateJobStatus(_ context.Context, id string, status job.Status) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j, ok := m.jobs[id]; ok {
		j.Status = status
	}
	return nil
}
func (m *mockStore) UpdateJobFull(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs[j.ID] = j
	return nil
}
func (m *mockStore) RecordAttempt(_ context.Context, l *job.AttemptLog) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attempts = append(m.attempts, l)
	return nil
}
func (m *mockStore) ListAttempts(_ context.Context, jobID string) ([]*job.AttemptLog, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*job.AttemptLog
	for _, a := range m.attempts {
		if a.JobID == jobID {
			out = append(out, a)
		}
	}
	return out, nil
}
func (m *mockStore) ListStuckJobs(_ context.Context, _ time.Time) ([]*job.Job, error) {
	return nil, nil
}

// --- Tests ---

func makeJob(maxRetries int) *job.Job {
	payload, _ := json.Marshal(map[string]string{"k": "v"})
	return &job.Job{
		ID:         uuid.New().String(),
		Type:       "test",
		Payload:    payload,
		Status:     job.StatusPending,
		MaxRetries: maxRetries,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}
}

func TestWorker_SuccessfulJob(t *testing.T) {
	q := &mockQueue{}
	s := newMockStore()

	j := makeJob(3)
	q.jobs = append(q.jobs, j)
	s.jobs[j.ID] = j

	processed := make(chan struct{})
	handlers := worker.HandlerMap{
		"test": func(_ context.Context, _ *job.Job) error {
			close(processed)
			return nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	w := worker.New("test-worker", q, s, handlers, newTestLogger())
	go w.Run(ctx)

	select {
	case <-processed:
	case <-time.After(2 * time.Second):
		t.Fatal("job was not processed within timeout")
	}
	cancel()

	// Give worker time to update status
	time.Sleep(50 * time.Millisecond)

	stored, err := s.GetJob(context.Background(), j.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if stored.Status != job.StatusDone {
		t.Errorf("expected done, got %q", stored.Status)
	}
	if len(q.acks) == 0 {
		t.Error("expected AckDone to be called")
	}
}

func TestWorker_FailureWithRetry(t *testing.T) {
	q := &mockQueue{}
	s := newMockStore()

	j := makeJob(3)
	q.jobs = append(q.jobs, j)
	s.jobs[j.ID] = j

	callCount := 0
	handlers := worker.HandlerMap{
		"test": func(_ context.Context, _ *job.Job) error {
			callCount++
			return errors.New("boom")
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	w := worker.New("test-worker", q, s, handlers, newTestLogger())
	// Run one iteration manually: claim + process
	w.Run(ctx)

	if callCount == 0 {
		t.Error("handler should have been called at least once")
	}
	if len(s.attempts) == 0 {
		t.Error("expected at least one attempt log")
	}
}

func TestWorker_ExhaustsRetries_MovesToDead(t *testing.T) {
	q := &mockQueue{}
	s := newMockStore()

	j := makeJob(1) // only 1 retry allowed
	q.jobs = append(q.jobs, j)
	s.jobs[j.ID] = j

	handlers := worker.HandlerMap{
		"test": func(_ context.Context, _ *job.Job) error {
			return errors.New("always fails")
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	w := worker.New("test-worker", q, s, handlers, newTestLogger())
	w.Run(ctx)

	stored, err := s.GetJob(context.Background(), j.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if stored.Status != job.StatusDead {
		t.Errorf("expected dead, got %q", stored.Status)
	}
	if len(q.dead) == 0 {
		t.Error("expected job in dead-letter queue")
	}
}

func TestWorker_UnknownType(t *testing.T) {
	q := &mockQueue{}
	s := newMockStore()

	j := makeJob(1)
	j.Type = "nonexistent"
	q.jobs = append(q.jobs, j)
	s.jobs[j.ID] = j

	handlers := worker.HandlerMap{} // no handlers registered

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	w := worker.New("test-worker", q, s, handlers, newTestLogger())
	w.Run(ctx)

	stored, _ := s.GetJob(context.Background(), j.ID)
	// Should end up dead after exhausting retries
	if stored.Status != job.StatusDead {
		t.Errorf("expected dead for unknown type, got %q", stored.Status)
	}
}

func newTestLogger() *slog.Logger {
	return slog.Default()
}
