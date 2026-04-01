package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/devanshwassista/queued/internal/job"
)

// Key constants for all Redis data structures used by QueueD.
const (
	KeyPending    = "queued:pending"    // LIST — jobs waiting to be picked up
	KeyProcessing = "queued:processing" // LIST — jobs currently being worked (Phase 2 fence)
	KeyRetry      = "queued:retry"      // ZSET — jobs scheduled for retry, score = Unix retry time (Phase 3)
	KeyDead       = "queued:dead"       // LIST — jobs that exhausted all retries (Phase 3)
	KeyPriority   = "queued:priority"   // ZSET — jobs with priority scores (Phase 6)
	KeyWorkers    = "queued:workers"    // HASH — worker registry (Phase 4)
)

// RedisQueue implements Queue backed by Redis.
type RedisQueue struct {
	rdb *redis.Client
}

// NewRedisQueue creates a RedisQueue and verifies the connection is alive.
func NewRedisQueue(addr string) (*RedisQueue, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return &RedisQueue{rdb: rdb}, nil
}

// Close closes the underlying Redis client.
func (q *RedisQueue) Close() error {
	return q.rdb.Close()
}

// --- Phase 1 ---

// Enqueue serialises the job to JSON and pushes it to the left of the pending list.
func (q *RedisQueue) Enqueue(ctx context.Context, j *job.Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return fmt.Errorf("marshal job: %w", err)
	}
	return q.rdb.LPush(ctx, KeyPending, data).Err()
}

// Dequeue blocks up to timeout waiting for a job on the pending list.
// Returns nil, nil if the timeout elapses with no job available.
func (q *RedisQueue) Dequeue(ctx context.Context, timeout time.Duration) (*job.Job, error) {
	result, err := q.rdb.BRPop(ctx, timeout, KeyPending).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("brpop: %w", err)
	}
	// BRPop returns [key, value]
	return unmarshalJob([]byte(result[1]))
}

// --- Phase 2 ---

// Claim atomically moves one job from pending → processing (LMOVE).
// This is the key operation that enables at-least-once delivery:
// the job is not discarded on worker crash; the heartbeat monitor can
// find it in KeyProcessing and re-enqueue it.
// Returns nil, nil when the queue is empty.
func (q *RedisQueue) Claim(ctx context.Context) (*job.Job, error) {
	data, err := q.rdb.LMove(ctx, KeyPending, KeyProcessing, "RIGHT", "LEFT").Bytes()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lmove: %w", err)
	}
	return unmarshalJob(data)
}

// AckDone removes the job from the processing fence.
// IMPORTANT: call this only after the Postgres status update has committed.
// If this order is reversed, a crash between LREM and the DB write leaves
// the job permanently stuck in "processing" with no Redis entry to reclaim.
func (q *RedisQueue) AckDone(ctx context.Context, j *job.Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return q.rdb.LRem(ctx, KeyProcessing, 1, data).Err()
}

// --- Phase 3 ---

// ScheduleRetry adds the job to the retry sorted set with score = retryAt Unix time.
// The retry scheduler polls this set and re-enqueues jobs whose time has come.
func (q *RedisQueue) ScheduleRetry(ctx context.Context, j *job.Job, retryAt time.Time) error {
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return q.rdb.ZAdd(ctx, KeyRetry, redis.Z{
		Score:  float64(retryAt.Unix()),
		Member: data,
	}).Err()
}

// DueRetries returns all jobs from the retry set whose scheduled time has passed,
// removing them from the set atomically via ZRANGEBYSCORE + ZREM in a pipeline.
func (q *RedisQueue) DueRetries(ctx context.Context) ([]*job.Job, error) {
	now := float64(time.Now().Unix())
	members, err := q.rdb.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     KeyRetry,
		Start:   "-inf",
		Stop:    now,
		ByScore: true,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("zrangebyscore: %w", err)
	}
	if len(members) == 0 {
		return nil, nil
	}

	// Remove from sorted set and re-enqueue in a pipeline to minimise round-trips.
	pipe := q.rdb.Pipeline()
	for _, m := range members {
		pipe.ZRem(ctx, KeyRetry, m)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("zrem pipeline: %w", err)
	}

	jobs := make([]*job.Job, 0, len(members))
	for _, m := range members {
		j, err := unmarshalJob([]byte(m))
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, nil
}

// MoveToDead pushes the job onto the dead-letter list.
// Jobs here have exhausted all retries and will not be processed again
// unless manually re-enqueued by an operator.
func (q *RedisQueue) MoveToDead(ctx context.Context, j *job.Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return q.rdb.LPush(ctx, KeyDead, data).Err()
}

// --- Phase 4 ---

// SetHeartbeat refreshes the worker's heartbeat key with a TTL.
// If the worker crashes, the key expires automatically and the monitor
// detects the worker as dead without any manual cleanup.
func (q *RedisQueue) SetHeartbeat(ctx context.Context, workerID string, ttl time.Duration) error {
	return q.rdb.Set(ctx, q.HeartbeatKey(workerID), time.Now().Unix(), ttl).Err()
}

// RegisterWorker adds the worker to the registry hash.
func (q *RedisQueue) RegisterWorker(ctx context.Context, workerID, metadata string) error {
	return q.rdb.HSet(ctx, KeyWorkers, workerID, metadata).Err()
}

// DeregisterWorker removes the worker from the registry on clean shutdown.
func (q *RedisQueue) DeregisterWorker(ctx context.Context, workerID string) error {
	return q.rdb.HDel(ctx, KeyWorkers, workerID).Err()
}

// ListWorkers returns all registered workers as a map of workerID → metadata JSON.
func (q *RedisQueue) ListWorkers(ctx context.Context) (map[string]string, error) {
	return q.rdb.HGetAll(ctx, KeyWorkers).Result()
}

// HeartbeatKey returns the Redis key for a worker's heartbeat.
func (q *RedisQueue) HeartbeatKey(workerID string) string {
	return fmt.Sprintf("queued:heartbeat:%s", workerID)
}

// --- Phase 6 ---

// priorityScore converts a job's priority and enqueue time into a sort key.
// Higher priority → more negative score → ZPOPMIN returns it first.
// Within the same priority, earlier enqueue time wins (smaller UnixNano).
func priorityScore(j *job.Job) float64 {
	return float64(j.Priority)*-1e10 + float64(j.CreatedAt.UnixNano())
}

// EnqueuePriority adds the job to the priority sorted set.
func (q *RedisQueue) EnqueuePriority(ctx context.Context, j *job.Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return q.rdb.ZAdd(ctx, KeyPriority, redis.Z{
		Score:  priorityScore(j),
		Member: data,
	}).Err()
}

// ClaimHighestPriority atomically pops the job with the lowest score
// (= highest priority) from the priority set.
// Returns nil, nil when the set is empty.
func (q *RedisQueue) ClaimHighestPriority(ctx context.Context) (*job.Job, error) {
	result, err := q.rdb.ZPopMin(ctx, KeyPriority, 1).Result()
	if err != nil {
		return nil, fmt.Errorf("zpopmin: %w", err)
	}
	if len(result) == 0 {
		return nil, nil
	}
	return unmarshalJob([]byte(result[0].Member.(string)))
}

// --- Utility ---

// Depth returns the number of jobs waiting in the pending list.
func (q *RedisQueue) Depth(ctx context.Context) (int64, error) {
	return q.rdb.LLen(ctx, KeyPending).Result()
}

func unmarshalJob(data []byte) (*job.Job, error) {
	var j job.Job
	if err := json.Unmarshal(data, &j); err != nil {
		return nil, fmt.Errorf("unmarshal job: %w", err)
	}
	return &j, nil
}
