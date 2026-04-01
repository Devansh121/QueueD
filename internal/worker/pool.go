package worker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/google/uuid"

	"github.com/devanshwassista/queued/internal/queue"
	"github.com/devanshwassista/queued/internal/store"
)

// Pool manages N concurrent Workers. All workers share the same queue and
// store but have independent IDs and run loops.
type Pool struct {
	workers []*Worker
	wg      sync.WaitGroup
}

// NewPool creates a pool of n workers and wires them up.
// Pass a logger, queue, store, and handler map; the pool assigns each
// worker a unique UUID.
func NewPool(n int, q queue.Queue, s store.Store, h HandlerMap, log *slog.Logger) *Pool {
	workers := make([]*Worker, n)
	for i := range workers {
		id := fmt.Sprintf("worker-%s", uuid.New().String()[:8])
		workers[i] = New(id, q, s, h, log.With("worker_id", id))
	}
	return &Pool{workers: workers}
}

// Start launches all workers as goroutines. They run until ctx is cancelled.
// Call Wait() to block until all workers have exited cleanly.
func (p *Pool) Start(ctx context.Context) {
	for _, w := range p.workers {
		p.wg.Add(1)
		go func(w *Worker) {
			defer p.wg.Done()
			w.Run(ctx)
		}(w)
	}
}

// Wait blocks until all workers have finished processing their current job
// and exited. Call after cancelling the context passed to Start.
func (p *Pool) Wait() {
	p.wg.Wait()
}
