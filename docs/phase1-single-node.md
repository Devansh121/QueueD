# Phase 1 — Single Node Queue

## What Was Built

A complete end-to-end job processing system on a single node:

| Component | File(s) | Purpose |
|-----------|---------|---------|
| Job schema | `internal/job/job.go` | Canonical `Job` struct with status lifecycle constants and `AttemptLog` |
| Config | `internal/config/config.go` | All env vars in one place (`REDIS_ADDR`, `POSTGRES_DSN`, etc.) |
| Postgres store | `internal/store/postgres_store.go` | Persists job state and attempt history; runs migrations on startup |
| SQL migrations | `internal/store/migrations/` | Schema for `jobs` and `attempt_logs` tables |
| Redis queue | `internal/queue/redis_queue.go` | `Enqueue` (LPUSH) and `Dequeue` (BRPOP) for simple single-worker use |
| HTTP API | `api/handlers.go`, `api/server.go` | `POST /jobs`, `GET /jobs/{id}`, `GET /metrics` |
| Worker | `internal/worker/worker.go` | Polls queue, runs handler, updates Postgres, applies retry/dead-letter logic |
| Worker pool | `internal/worker/pool.go` | Launches N workers as goroutines with graceful shutdown via context |
| Entrypoints | `cmd/server/main.go`, `cmd/worker/main.go` | Wire dependencies and start processes |

---

## Key Design Decisions

### Why BRPOP for Phase 1 but LMOVE from Phase 2?

Phase 1 uses `Dequeue` (BRPOP) as the simplest possible way to receive a job. The problem: BRPOP removes the job from the list immediately. If the worker crashes after receiving but before completing the job, **the job is lost**.

Phase 2 replaces this with `Claim` (LMOVE), which moves the job from `queue:pending` to `queue:processing` atomically. The job is never discarded — it sits in `queue:processing` until either:
- `AckDone` removes it after successful processing, or
- The heartbeat monitor (Phase 4) reclaims it if the worker dies

This is the core mechanism behind at-least-once delivery.

### Why `json.RawMessage` for payload?

The queue layer is polymorphic — it doesn't know what's inside a job's payload. Using `json.RawMessage` (a `[]byte` alias) passes the raw bytes through untouched from HTTP → Redis → worker. Each handler then decodes the payload into its own type based on `job.Type`. This avoids forcing all payload types to be known at compile time in the queue package.

### Why embed SQL migrations instead of a migration framework?

The `//go:embed migrations/*.sql` directive bundles the SQL files into the binary. The migration runner sorts them lexicographically and executes them in order; all statements use `IF NOT EXISTS` making it idempotent. For a learning project this is 30 lines vs. adding a dependency and abstracting the concept you're trying to understand.

### Ack ordering matters

In `onSuccess`, the Postgres write (`store.UpdateJobStatus(done)`) happens **before** `queue.AckDone` (LREM). This ordering is intentional and critical:

```
1. store.UpdateJobStatus(done)   ← must commit first
2. queue.AckDone(j)              ← only then remove from fence
```

If these were reversed and a crash occurred between step 1 and 2, the DB would show `done` but Redis would still have the job in `queue:processing`. The heartbeat monitor would re-enqueue it, causing a duplicate. The current ordering means a crash between steps leaves the job in `queue:processing` as `done` — the monitor sees it as stuck but the Postgres status is already correct. The worker that re-processes it will find it already done (this is the "at-least-once" part; true exactly-once would require distributed transactions).

---

## Problems Hit

**Problem**: `scanJob` and `scanJobRow` duplicated the same scan logic.
**Fix**: Both are kept for now (one for `*sql.Row`, one for `*sql.Rows`) because Go's type system doesn't let you abstract over them easily without reflection. The duplication is small and explicit.

**Problem**: Worker test needed a full queue interface mock — 12 methods.
**Fix**: Wrote `mockQueue` in `worker_test.go` implementing all methods with no-ops. This is verbose but educational — you see exactly what the interface contract is.

---

## How to Run

```bash
# Start infrastructure
make up

# Terminal 1: HTTP API
make server

# Terminal 2: Worker (4 goroutines by default)
make worker

# Enqueue a job
curl -s -X POST http://localhost:8080/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type":"echo","payload":{"message":"hello world"}}' | jq

# Check job status
curl -s http://localhost:8080/jobs/<id> | jq

# Check queue depth
curl -s http://localhost:8080/metrics | jq
```

---

## Lessons Learned

- **Atomic operations are load-bearing.** BRPOP looks fine in isolation but creates a reliability hole the moment you add fault tolerance requirements.
- **Interfaces from day one.** Writing `queue.Queue` and `store.Store` as interfaces before implementations meant tests didn't need Redis or Postgres at all.
- **Signal-based shutdown.** `signal.NotifyContext` is the idiomatic Go pattern for graceful shutdown. The context propagates cancellation through the entire call tree automatically.

---

## What Comes Next (Phase 2)

The worker currently uses `Dequeue` (BRPOP). Phase 2 switches to `Claim` (LMOVE) and adds the processing fence, enabling multiple workers to compete for jobs without double-processing.
