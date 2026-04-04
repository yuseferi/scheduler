package scheduler

import (
	"context"
	"sort"
	"sync"
	"time"
)

// MemoryStore is an in-memory Store implementation for tests and local development.
type MemoryStore struct {
	mu          sync.Mutex
	jobs        map[string]*Job
	idempotency map[string]string
	leaseIDs    map[string]string
}

// NewMemoryStore creates an empty in-memory scheduler store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		jobs:        make(map[string]*Job),
		idempotency: make(map[string]string),
		leaseIDs:    make(map[string]string),
	}
}

// Enqueue stores a new job in memory.
func (s *MemoryStore) Enqueue(_ context.Context, job *Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.jobs[job.ID]; ok {
		return ErrDuplicateJobID
	}
	if job.IdempotencyKey != "" {
		if _, ok := s.idempotency[job.IdempotencyKey]; ok {
			return ErrDuplicateKey
		}
		s.idempotency[job.IdempotencyKey] = job.ID
	}
	s.jobs[job.ID] = cloneJob(job)
	return nil
}

// PromoteDueJobs moves due jobs from scheduled or retry_wait to ready.
func (s *MemoryStore) PromoteDueJobs(_ context.Context, queues []string, now time.Time, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, job := range s.orderedJobs(queues) {
		if count >= limit {
			break
		}
		if (job.State == JobStateScheduled || job.State == JobStateRetryWait) && !job.RunAt.After(now) {
			job.State = JobStateReady
			job.UpdatedAt = now
			count++
		}
	}
	return count, nil
}

// LeaseJobs leases ready jobs to the given worker.
func (s *MemoryStore) LeaseJobs(_ context.Context, queues []string, workerID string, now time.Time, limit int, leaseDuration time.Duration) ([]*Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var leases []*Lease
	for _, job := range s.orderedJobs(queues) {
		if len(leases) >= limit {
			break
		}
		if job.State != JobStateReady {
			continue
		}
		job.State = JobStateLeased
		job.Attempts++
		job.LeaseOwner = workerID
		job.LeaseExpiresAt = now.Add(leaseDuration)
		job.UpdatedAt = now
		leaseID := makeLeaseID(workerID, job.ID, now)
		s.leaseIDs[job.ID] = leaseID
		leases = append(leases, &Lease{
			Job:            cloneJob(job),
			LeaseID:        leaseID,
			LeaseOwner:     workerID,
			LeaseExpiresAt: job.LeaseExpiresAt,
		})
	}
	return leases, nil
}

// RenewLease renews a single lease by delegating to RenewLeases.
func (s *MemoryStore) RenewLease(_ context.Context, jobID, leaseID string, now time.Time, leaseDuration time.Duration) error {
	return s.RenewLeases(context.Background(), []LeaseRenewal{{JobID: jobID, LeaseID: leaseID}}, now, leaseDuration)
}

// RenewLeases renews multiple active leases in memory.
func (s *MemoryStore) RenewLeases(_ context.Context, renewals []LeaseRenewal, now time.Time, leaseDuration time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, renewal := range renewals {
		job, ok := s.jobs[renewal.JobID]
		if !ok {
			return ErrJobNotFound
		}
		if s.leaseIDs[renewal.JobID] != renewal.LeaseID || job.State != JobStateLeased {
			return ErrLeaseConflict
		}
		job.LeaseExpiresAt = now.Add(leaseDuration)
		job.UpdatedAt = now
	}
	return nil
}

// Ack marks a single leased job as successful by delegating to CompleteLeases.
func (s *MemoryStore) Ack(_ context.Context, jobID, leaseID string, now time.Time) error {
	return s.CompleteLeases(context.Background(), []LeaseCompletion{{JobID: jobID, LeaseID: leaseID, FinishedAt: now}})
}

// CompleteLeases applies the final outcomes for multiple leased jobs.
func (s *MemoryStore) CompleteLeases(_ context.Context, completions []LeaseCompletion) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, completion := range completions {
		job, ok := s.jobs[completion.JobID]
		if !ok {
			return ErrJobNotFound
		}
		if s.leaseIDs[completion.JobID] != completion.LeaseID || job.State != JobStateLeased {
			return ErrLeaseConflict
		}
		job.LastError = completion.Failure
		job.LastFinishedAt = completion.FinishedAt
		job.LeaseOwner = ""
		job.LeaseExpiresAt = time.Time{}
		job.UpdatedAt = completion.FinishedAt
		switch {
		case completion.Failure == "":
			job.State = JobStateSucceeded
		case completion.Dead:
			job.State = JobStateDead
		default:
			job.State = JobStateRetryWait
			job.RunAt = completion.RetryAt
		}
		delete(s.leaseIDs, completion.JobID)
	}
	return nil
}

// Fail marks a single leased job as failed by delegating to CompleteLeases.
func (s *MemoryStore) Fail(_ context.Context, jobID, leaseID string, now, retryAt time.Time, failure string, dead bool) error {
	return s.CompleteLeases(context.Background(), []LeaseCompletion{{
		JobID:      jobID,
		LeaseID:    leaseID,
		FinishedAt: now,
		RetryAt:    retryAt,
		Failure:    failure,
		Dead:       dead,
	}})
}

// RecoverExpiredLeases returns expired leases back to the ready state.
func (s *MemoryStore) RecoverExpiredLeases(_ context.Context, queues []string, now time.Time, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, job := range s.orderedJobs(queues) {
		if count >= limit {
			break
		}
		if job.State == JobStateLeased && !job.LeaseExpiresAt.After(now) {
			job.State = JobStateReady
			job.LeaseOwner = ""
			job.LeaseExpiresAt = time.Time{}
			job.UpdatedAt = now
			delete(s.leaseIDs, job.ID)
			count++
		}
	}
	return count, nil
}

// Stats returns queue-level job counts grouped by state.
func (s *MemoryStore) Stats(_ context.Context, queues []string) ([]Stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stats := make(map[string]*Stats, len(queues))
	for _, q := range queues {
		stats[q] = &Stats{Queue: q}
	}
	for _, job := range s.jobs {
		if _, ok := stats[job.Queue]; !ok {
			continue
		}
		switch job.State {
		case JobStateScheduled:
			stats[job.Queue].Scheduled++
		case JobStateReady:
			stats[job.Queue].Ready++
		case JobStateLeased:
			stats[job.Queue].Leased++
		case JobStateRetryWait:
			stats[job.Queue].RetryWait++
		case JobStateSucceeded:
			stats[job.Queue].Succeeded++
		case JobStateDead:
			stats[job.Queue].Dead++
		}
	}
	out := make([]Stats, 0, len(stats))
	for _, q := range queues {
		out = append(out, *stats[q])
	}
	return out, nil
}

func (s *MemoryStore) orderedJobs(queues []string) []*Job {
	allowed := make(map[string]struct{}, len(queues))
	for _, q := range queues {
		allowed[q] = struct{}{}
	}
	out := make([]*Job, 0, len(s.jobs))
	for _, job := range s.jobs {
		if _, ok := allowed[job.Queue]; ok {
			out = append(out, job)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RunAt.Equal(out[j].RunAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].RunAt.Before(out[j].RunAt)
	})
	return out
}
