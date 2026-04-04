package scheduler

import (
	"context"
	"time"
)

// Stats contains queue-level job counts grouped by lifecycle state.
type Stats struct {
	Queue     string
	Scheduled int64
	Ready     int64
	Leased    int64
	RetryWait int64
	Succeeded int64
	Dead      int64
}

// LeaseRenewal identifies a leased job that should have its lease extended.
type LeaseRenewal struct {
	JobID   string
	LeaseID string
}

// LeaseCompletion describes the final outcome for a leased job.
type LeaseCompletion struct {
	JobID      string
	LeaseID    string
	FinishedAt time.Time
	RetryAt    time.Time
	Failure    string
	Dead       bool
}

// Store defines the persistence contract used by producers and workers.
type Store interface {
	// Enqueue persists a new job record.
	Enqueue(context.Context, *Job) error
	// PromoteDueJobs moves due scheduled or retrying jobs into the ready state.
	PromoteDueJobs(context.Context, []string, time.Time, int) (int, error)
	// LeaseJobs claims up to limit ready jobs for a worker for the given lease duration.
	LeaseJobs(context.Context, []string, string, time.Time, int, time.Duration) ([]*Lease, error)
	// RenewLeases extends one or more active leases owned by a worker.
	RenewLeases(context.Context, []LeaseRenewal, time.Time, time.Duration) error
	// CompleteLeases records the final outcome for one or more leased jobs.
	CompleteLeases(context.Context, []LeaseCompletion) error
	// RenewLease extends a single active lease.
	RenewLease(context.Context, string, string, time.Time, time.Duration) error
	// Ack marks a leased job as successful.
	Ack(context.Context, string, string, time.Time) error
	// Fail marks a leased job as failed and optionally schedules a retry.
	Fail(context.Context, string, string, time.Time, time.Time, string, bool) error
	// RecoverExpiredLeases returns expired leases back to the ready state.
	RecoverExpiredLeases(context.Context, []string, time.Time, int) (int, error)
	// Stats returns queue-level lifecycle counts for the requested queues.
	Stats(context.Context, []string) ([]Stats, error)
}
