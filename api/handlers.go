package api

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/devanshwassista/queued/internal/job"
)

// createJobRequest is the JSON body accepted by POST /jobs.
type createJobRequest struct {
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	Priority   int             `json:"priority"`
	MaxRetries int             `json:"max_retries"`
}

// createJobResponse is returned on a successful enqueue.
type createJobResponse struct {
	ID string `json:"id"`
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var req createJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if req.Type == "" {
		writeError(w, http.StatusBadRequest, "type is required")
		return
	}
	if len(req.Payload) == 0 {
		writeError(w, http.StatusBadRequest, "payload is required")
		return
	}
	if req.MaxRetries == 0 {
		req.MaxRetries = 3
	}

	now := time.Now().UTC()
	j := &job.Job{
		ID:         uuid.New().String(),
		Type:       req.Type,
		Payload:    req.Payload,
		Status:     job.StatusPending,
		Priority:   req.Priority,
		MaxRetries: req.MaxRetries,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	if err := job.Validate(j); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	ctx := r.Context()
	if err := s.store.CreateJob(ctx, j); err != nil {
		s.logger.Error("store.CreateJob failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to persist job")
		return
	}
	if err := s.queue.Enqueue(ctx, j); err != nil {
		s.logger.Error("queue.Enqueue failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to enqueue job")
		return
	}

	s.logger.Info("job enqueued", "job_id", j.ID, "job_type", j.Type)
	writeJSON(w, http.StatusCreated, createJobResponse{ID: j.ID})
}

// jobDetailResponse includes the job plus its attempt history.
type jobDetailResponse struct {
	*job.Job
	Attempts []*job.AttemptLog `json:"attempt_history,omitempty"`
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "id is required")
		return
	}

	ctx := r.Context()
	j, err := s.store.GetJob(ctx, id)
	if err != nil {
		s.logger.Error("store.GetJob failed", "error", err, "job_id", id)
		writeError(w, http.StatusNotFound, "job not found")
		return
	}

	attempts, err := s.store.ListAttempts(ctx, id)
	if err != nil {
		s.logger.Error("store.ListAttempts failed", "error", err, "job_id", id)
		// Non-fatal: return the job without attempt history
		attempts = nil
	}

	writeJSON(w, http.StatusOK, jobDetailResponse{Job: j, Attempts: attempts})
}

// metricsResponse holds a snapshot of queue health.
type metricsResponse struct {
	QueueDepth int64 `json:"queue_depth"`
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	depth, err := s.queue.Depth(r.Context())
	if err != nil {
		s.logger.Error("queue.Depth failed", "error", err)
		depth = -1
	}
	writeJSON(w, http.StatusOK, metricsResponse{QueueDepth: depth})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
