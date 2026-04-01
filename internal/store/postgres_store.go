package store

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"sort"
	"strings"
	"time"

	_ "github.com/lib/pq"

	"github.com/devanshwassista/queued/internal/job"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// PostgresStore implements Store backed by a Postgres database.
type PostgresStore struct {
	db *sql.DB
}

// New opens a Postgres connection, runs any pending migrations, and returns
// a ready-to-use store. The caller should defer db.Close() on the returned store.
func New(dsn string) (*PostgresStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	s := &PostgresStore{db: db}
	if err := s.migrate(); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return s, nil
}

// Close closes the underlying database connection.
func (s *PostgresStore) Close() error {
	return s.db.Close()
}

// migrate runs all SQL files in migrations/ in lexicographic order.
// It is idempotent because every statement uses IF NOT EXISTS.
func (s *PostgresStore) migrate() error {
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		return err
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		data, err := migrationFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			return fmt.Errorf("read migration %s: %w", e.Name(), err)
		}
		if _, err := s.db.Exec(string(data)); err != nil {
			return fmt.Errorf("run migration %s: %w", e.Name(), err)
		}
	}
	return nil
}

func (s *PostgresStore) CreateJob(ctx context.Context, j *job.Job) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO jobs
			(id, type, payload, status, priority, attempts, max_retries,
			 worker_id, fail_reason, created_at, updated_at, scheduled_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		j.ID, j.Type, []byte(j.Payload), string(j.Status),
		j.Priority, j.Attempts, j.MaxRetries,
		j.WorkerID, j.FailReason, j.CreatedAt, j.UpdatedAt, j.ScheduledAt,
	)
	return err
}

func (s *PostgresStore) GetJob(ctx context.Context, id string) (*job.Job, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, type, payload, status, priority, attempts, max_retries,
		       worker_id, fail_reason, created_at, updated_at, scheduled_at
		FROM jobs WHERE id = $1`, id)
	return scanJob(row)
}

func (s *PostgresStore) UpdateJobStatus(ctx context.Context, id string, status job.Status) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE jobs SET status = $1, updated_at = $2 WHERE id = $3`,
		string(status), time.Now(), id,
	)
	return err
}

func (s *PostgresStore) UpdateJobFull(ctx context.Context, j *job.Job) error {
	j.UpdatedAt = time.Now()
	_, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET status=$1, attempts=$2, worker_id=$3, fail_reason=$4,
		    scheduled_at=$5, updated_at=$6
		WHERE id=$7`,
		string(j.Status), j.Attempts, j.WorkerID, j.FailReason,
		j.ScheduledAt, j.UpdatedAt, j.ID,
	)
	return err
}

func (s *PostgresStore) RecordAttempt(ctx context.Context, log *job.AttemptLog) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO attempt_logs (job_id, attempt, worker_id, started_at, finished_at, error)
		VALUES ($1,$2,$3,$4,$5,$6)`,
		log.JobID, log.Attempt, log.WorkerID,
		log.StartedAt, log.FinishedAt, log.Error,
	)
	return err
}

func (s *PostgresStore) ListAttempts(ctx context.Context, jobID string) ([]*job.AttemptLog, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT job_id, attempt, worker_id, started_at, finished_at, error
		FROM attempt_logs WHERE job_id = $1 ORDER BY attempt ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var logs []*job.AttemptLog
	for rows.Next() {
		l := &job.AttemptLog{}
		if err := rows.Scan(&l.JobID, &l.Attempt, &l.WorkerID,
			&l.StartedAt, &l.FinishedAt, &l.Error); err != nil {
			return nil, err
		}
		logs = append(logs, l)
	}
	return logs, rows.Err()
}

func (s *PostgresStore) ListStuckJobs(ctx context.Context, before time.Time) ([]*job.Job, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, type, payload, status, priority, attempts, max_retries,
		       worker_id, fail_reason, created_at, updated_at, scheduled_at
		FROM jobs
		WHERE status = 'processing' AND updated_at < $1`, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []*job.Job
	for rows.Next() {
		j, err := scanJobRow(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

// scanJob scans a *sql.Row (single-row query result).
func scanJob(row *sql.Row) (*job.Job, error) {
	j := &job.Job{}
	var status string
	var payload []byte
	err := row.Scan(
		&j.ID, &j.Type, &payload, &status,
		&j.Priority, &j.Attempts, &j.MaxRetries,
		&j.WorkerID, &j.FailReason,
		&j.CreatedAt, &j.UpdatedAt, &j.ScheduledAt,
	)
	if err != nil {
		return nil, err
	}
	j.Payload = payload
	j.Status = job.Status(status)
	return j, nil
}

// scanJobRow scans a *sql.Rows (multi-row query result).
func scanJobRow(rows *sql.Rows) (*job.Job, error) {
	j := &job.Job{}
	var status string
	var payload []byte
	err := rows.Scan(
		&j.ID, &j.Type, &payload, &status,
		&j.Priority, &j.Attempts, &j.MaxRetries,
		&j.WorkerID, &j.FailReason,
		&j.CreatedAt, &j.UpdatedAt, &j.ScheduledAt,
	)
	if err != nil {
		return nil, err
	}
	j.Payload = payload
	j.Status = job.Status(status)
	return j, nil
}
