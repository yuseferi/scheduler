package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"time"
)

// JobState describes the lifecycle state of a job.
type JobState string

const (
	// JobStateScheduled indicates a job is waiting for its run_at time.
	JobStateScheduled JobState = "scheduled"
	// JobStateReady indicates a job is available to be leased by a worker.
	JobStateReady JobState = "ready"
	// JobStateLeased indicates a worker currently owns the job lease.
	JobStateLeased JobState = "leased"
	// JobStateRetryWait indicates a job is waiting for its retry backoff window.
	JobStateRetryWait JobState = "retry_wait"
	// JobStateSucceeded indicates a job completed successfully.
	JobStateSucceeded JobState = "succeeded"
	// JobStateDead indicates a job exhausted retries and will not be retried automatically.
	JobStateDead JobState = "dead"
)

// Job is the persisted unit of work handled by the scheduler.
type Job struct {
	ID             string            `json:"id"`
	Queue          string            `json:"queue"`
	QueueVersion   int               `json:"queue_version"`
	Partition      int               `json:"partition"`
	Type           string            `json:"type"`
	Payload        json.RawMessage   `json:"payload"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	State          JobState          `json:"state"`
	RunAt          time.Time         `json:"run_at"`
	CreatedAt      time.Time         `json:"created_at"`
	UpdatedAt      time.Time         `json:"updated_at"`
	Timeout        time.Duration     `json:"timeout"`
	Attempts       int               `json:"attempts"`
	MaxRetries     int               `json:"max_retries"`
	LastError      string            `json:"last_error,omitempty"`
	LeaseOwner     string            `json:"lease_owner,omitempty"`
	LeaseExpiresAt time.Time         `json:"lease_expires_at,omitempty"`
	LastFinishedAt time.Time         `json:"last_finished_at,omitempty"`
}

// EnqueueOptions describes a job to be created by a Producer.
type EnqueueOptions struct {
	ID             string
	Queue          string
	Type           string
	Payload        []byte
	Metadata       map[string]string
	IdempotencyKey string
	RunAt          time.Time
	Timeout        time.Duration
	MaxRetries     int
}

// Validate verifies enqueue options before a job is created.
func (o EnqueueOptions) Validate(now time.Time) error {
	if o.Type == "" {
		return errors.New("type is required")
	}
	if o.Queue == "" {
		return errors.New("queue is required")
	}
	if o.RunAt.IsZero() {
		return errors.New("run_at is required")
	}
	if o.MaxRetries < 0 {
		return errors.New("max_retries must be >= 0")
	}
	if o.Timeout < 0 {
		return errors.New("timeout must be >= 0")
	}
	if o.RunAt.Before(now.Add(-1 * time.Minute)) {
		return errors.New("run_at is too far in the past")
	}
	return nil
}

// RetryPolicy controls retry backoff timing and attempt limits.
type RetryPolicy struct {
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Multiplier     float64
}

// Validate verifies that the retry policy is internally consistent.
func (p RetryPolicy) Validate() error {
	if p.MaxRetries < 0 {
		return errors.New("max retries must be >= 0")
	}
	if p.InitialBackoff <= 0 {
		return errors.New("initial backoff must be > 0")
	}
	if p.MaxBackoff < p.InitialBackoff {
		return errors.New("max backoff must be >= initial backoff")
	}
	if p.Multiplier < 1 {
		return errors.New("multiplier must be >= 1")
	}
	return nil
}

// Backoff returns the retry delay for the given attempt count.
func (p RetryPolicy) Backoff(attempt int) time.Duration {
	if attempt <= 0 {
		return p.InitialBackoff
	}
	backoff := float64(p.InitialBackoff)
	for i := 1; i < attempt; i++ {
		backoff *= p.Multiplier
		if time.Duration(backoff) >= p.MaxBackoff {
			return p.MaxBackoff
		}
	}
	d := time.Duration(backoff)
	if d > p.MaxBackoff {
		return p.MaxBackoff
	}
	return d
}

// Handler processes a leased job.
type Handler func(context.Context, *Job) error

// Lease describes temporary ownership of a job by a worker.
type Lease struct {
	Job            *Job
	LeaseID        string
	LeaseOwner     string
	LeaseExpiresAt time.Time
}

func cloneJob(job *Job) *Job {
	if job == nil {
		return nil
	}
	out := *job
	if job.Payload != nil {
		out.Payload = append([]byte(nil), job.Payload...)
	}
	if job.Metadata != nil {
		out.Metadata = make(map[string]string, len(job.Metadata))
		for k, v := range job.Metadata {
			out.Metadata[k] = v
		}
	}
	return &out
}

func makeLeaseID(owner, jobID string, now time.Time) string {
	return fmt.Sprintf("%s:%s:%d", owner, jobID, now.UnixNano())
}

func hashString(value string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(value))
	return h.Sum32()
}
