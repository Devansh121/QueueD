package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/devanshwassista/queued/api"
	"github.com/devanshwassista/queued/internal/job"
)

// --- Minimal mocks for API handler tests ---

type memQueue struct {
	mu   sync.Mutex
	jobs []*job.Job
}

func (m *memQueue) Enqueue(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs = append(m.jobs, j)
	return nil
}
func (m *memQueue) Dequeue(_ context.Context, _ time.Duration) (*job.Job, error)     { return nil, nil }
func (m *memQueue) Claim(_ context.Context) (*job.Job, error)                        { return nil, nil }
func (m *memQueue) AckDone(_ context.Context, _ *job.Job) error                      { return nil }
func (m *memQueue) ScheduleRetry(_ context.Context, _ *job.Job, _ time.Time) error   { return nil }
func (m *memQueue) DueRetries(_ context.Context) ([]*job.Job, error)                 { return nil, nil }
func (m *memQueue) MoveToDead(_ context.Context, _ *job.Job) error                   { return nil }
func (m *memQueue) SetHeartbeat(_ context.Context, _ string, _ time.Duration) error  { return nil }
func (m *memQueue) RegisterWorker(_ context.Context, _, _ string) error              { return nil }
func (m *memQueue) DeregisterWorker(_ context.Context, _ string) error               { return nil }
func (m *memQueue) ListWorkers(_ context.Context) (map[string]string, error)         { return nil, nil }
func (m *memQueue) HeartbeatKey(id string) string                                    { return id }
func (m *memQueue) EnqueuePriority(_ context.Context, j *job.Job) error              { return m.Enqueue(context.Background(), j) }
func (m *memQueue) ClaimHighestPriority(_ context.Context) (*job.Job, error)         { return nil, nil }
func (m *memQueue) Depth(_ context.Context) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return int64(len(m.jobs)), nil
}

type memStore struct {
	mu   sync.Mutex
	jobs map[string]*job.Job
}

func newMemStore() *memStore { return &memStore{jobs: make(map[string]*job.Job)} }

func (m *memStore) CreateJob(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs[j.ID] = j
	return nil
}
func (m *memStore) GetJob(_ context.Context, id string) (*job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return nil, errors.New("not found")
	}
	return j, nil
}
func (m *memStore) UpdateJobStatus(_ context.Context, id string, s job.Status) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j, ok := m.jobs[id]; ok {
		j.Status = s
	}
	return nil
}
func (m *memStore) UpdateJobFull(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs[j.ID] = j
	return nil
}
func (m *memStore) RecordAttempt(_ context.Context, _ *job.AttemptLog) error { return nil }
func (m *memStore) ListAttempts(_ context.Context, _ string) ([]*job.AttemptLog, error) {
	return nil, nil
}
func (m *memStore) ListStuckJobs(_ context.Context, _ time.Time) ([]*job.Job, error) {
	return nil, nil
}

func newTestServer() http.Handler {
	return api.NewServer(&memQueue{}, newMemStore(), slog.Default())
}

// --- Tests ---

func TestCreateJob_Success(t *testing.T) {
	srv := newTestServer()
	body := `{"type":"email","payload":{"to":"a@b.com"}}`
	req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()

	srv.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rr.Code, rr.Body.String())
	}

	var resp map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp["id"] == "" {
		t.Error("expected non-empty id in response")
	}
}

func TestCreateJob_MissingType(t *testing.T) {
	srv := newTestServer()
	body := `{"payload":{"k":"v"}}`
	req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()

	srv.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}

func TestCreateJob_MissingPayload(t *testing.T) {
	srv := newTestServer()
	body := `{"type":"email"}`
	req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()

	srv.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}

func TestGetJob_NotFound(t *testing.T) {
	srv := newTestServer()
	req := httptest.NewRequest(http.MethodGet, "/jobs/nonexistent-id", nil)
	rr := httptest.NewRecorder()

	srv.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestGetJob_Found(t *testing.T) {
	q := &memQueue{}
	s := newMemStore()
	srv := api.NewServer(q, s, slog.Default())

	// Create a job first
	payload, _ := json.Marshal(map[string]string{"k": "v"})
	j := &job.Job{
		ID:        "test-job-123",
		Type:      "test",
		Payload:   payload,
		Status:    job.StatusPending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	_ = s.CreateJob(context.Background(), j)

	req := httptest.NewRequest(http.MethodGet, "/jobs/test-job-123", nil)
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestMetrics(t *testing.T) {
	srv := newTestServer()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rr := httptest.NewRecorder()

	srv.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var resp map[string]int64
	if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if _, ok := resp["queue_depth"]; !ok {
		t.Error("expected queue_depth in response")
	}
}
