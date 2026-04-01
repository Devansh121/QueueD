package api

import (
	"log/slog"
	"net/http"

	"github.com/devanshwassista/queued/internal/queue"
	"github.com/devanshwassista/queued/internal/store"
)

// Server wires the HTTP mux and holds shared dependencies.
type Server struct {
	mux    *http.ServeMux
	queue  queue.Queue
	store  store.Store
	logger *slog.Logger
}

// NewServer creates a Server and registers all routes.
func NewServer(q queue.Queue, s store.Store, log *slog.Logger) *Server {
	srv := &Server{
		mux:    http.NewServeMux(),
		queue:  q,
		store:  s,
		logger: log,
	}
	srv.routes()
	return srv
}

func (s *Server) routes() {
	s.mux.HandleFunc("POST /jobs", s.handleCreateJob)
	s.mux.HandleFunc("GET /jobs/{id}", s.handleGetJob)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
}

// ServeHTTP implements http.Handler, allowing the Server to be passed
// directly to http.ListenAndServe.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}
