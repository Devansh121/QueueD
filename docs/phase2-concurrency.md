# Phase 2 — Multiple Workers + Concurrency

## What Was Built

| Component | File(s) | Purpose |
|-----------|---------|---------|
| Worker pool | `internal/worker/pool.go` | Spawns N workers as goroutines, drains on shutdown |
| Atomic claim | `internal/queue/redis_queue.go` → `Claim` | LMOVE pending → processing (no double-pickup) |
| Ack fence | `internal/queue/redis_queue.go` → `AckDone` | LREM from processing only after DB write commits |
| Graceful shutdown | `cmd/worker/main.go` | SIGTERM → context cancel → pool.Wait() |
| Concurrency tests | `internal/worker/pool_test.go` | 200 jobs × 8 workers, zero duplicates; graceful shutdown |

---

## The Core Problem: Why BRPOP Isn't Enough

Phase 1 used `Dequeue` (BRPOP). BRPOP atomically removes the job from the list and returns it to the caller. That sounds fine — but atomicity here only means "one worker gets the job". The problem is what happens next:

```
Worker A: BRPOP → gets job-123 (removed from Redis)
Worker A: crashes before writing to Postgres
job-123: gone forever
```

BRPOP gives you **at-most-once delivery**. The job is gone from Redis the moment it's popped, with no way to recover it.

## The Fix: LMOVE + Processing Fence

`Claim` uses LMOVE instead:

```
LMOVE queue:pending queue:processing RIGHT LEFT
```

This atomically moves the job from the pending list to a processing list — it's never discarded. The processing list is the "fence": jobs sit there until explicitly acknowledged.

```
Worker A: LMOVE → job-123 moves pending → processing
Worker A: crashes
job-123: still in queue:processing ← heartbeat monitor reclaims this (Phase 4)

Worker A: LMOVE → job-123 moves pending → processing  
Worker A: succeeds, DB write commits
Worker A: AckDone → LREM removes job-123 from processing
```

## Why Two Workers Can't Claim the Same Job

LMOVE is atomic at the Redis level — it executes as a single command with no gap between the read and the write. When two workers race:

```
Worker A: LMOVE queue:pending queue:processing → gets job-123
Worker B: LMOVE queue:pending queue:processing → gets job-456 (or nil if empty)
```

Redis serialises all commands. Worker B's LMOVE sees the list *after* Worker A's already ran. There is no window where both workers see the same job.

This is what the `TestPool_NoDuplicateProcessing` integration test verifies: 200 jobs × 8 workers, every job processed exactly once.

## Ack Ordering

```go
// worker.go — onSuccess
store.UpdateJobStatus(ctx, j.ID, job.StatusDone)  // 1. DB write first
queue.AckDone(ctx, j)                              // 2. then remove from fence
```

This order is non-negotiable. If reversed:

```
AckDone (LREM)         ← job removed from processing fence
← crash here
store.UpdateJobStatus  ← never runs
```

Result: job is gone from Redis and Postgres still shows `processing`. No way to recover it. The current order means a crash between steps leaves the job in `queue:processing` as `done` in Postgres — the heartbeat monitor re-enqueues it, the worker re-processes it and finds the DB already updated. That's the "at-least-once" guarantee in practice.

## Graceful Shutdown

```
SIGTERM
  → signal.NotifyContext cancels ctx
  → pool.Start(ctx) workers see ctx.Done()
  → each worker finishes its current job, then exits Run loop
  → pool.Wait() unblocks when all goroutines return
```

Workers do not abandon in-flight jobs on shutdown. The `TestPool_GracefulShutdown` test verifies this: a slow 500ms job completes fully even after the context is cancelled.

---

## Lessons Learned

- **Atomic != safe end-to-end.** BRPOP is atomic but still loses jobs on crash. The right question isn't "is this operation atomic?" but "what state is the system in if I crash at any point?"
- **The processing fence is a durability primitive.** It converts a volatile pop into a recoverable claim. Every serious queue system (BullMQ, Sidekiq, Celery) has an equivalent.
- **Test concurrent correctness explicitly.** Race conditions don't show up in sequential tests. The 200-job × 8-worker test is the only way to be confident LMOVE actually prevents double-processing.

---

## What Comes Next (Phase 3)

The processing fence protects against worker crashes, but what about jobs that fail intentionally? Phase 3 adds retry logic with exponential backoff and a dead-letter queue for jobs that exhaust all retries.
