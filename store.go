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
	Enqueue(context.Context, *Job) error
	PromoteDueJobs(context.Context, []string, time.Time, int) (int, error)
	LeaseJobs(context.Context, []string, string, time.Time, int, time.Duration) ([]*Lease, error)
	RenewLeases(context.Context, []LeaseRenewal, time.Time, time.Duration) error
	CompleteLeases(context.Context, []LeaseCompletion) error
	RenewLease(context.Context, string, string, time.Time, time.Duration) error
	Ack(context.Context, string, string, time.Time) error
	Fail(context.Context, string, string, time.Time, time.Time, string, bool) error
	RecoverExpiredLeases(context.Context, []string, time.Time, int) (int, error)
	Stats(context.Context, []string) ([]Stats, error)
}
