package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

func TestMemoryStoreRejectsDuplicateIdentifiers(t *testing.T) {
	store := NewMemoryStore()
	now := time.Now().UTC()
	job := &Job{
		ID:             "job-1",
		Queue:          "default",
		Type:           "demo",
		Payload:        []byte(`{}`),
		IdempotencyKey: "idem-1",
		State:          JobStateReady,
		RunAt:          now,
		CreatedAt:      now,
		UpdatedAt:      now,
		Timeout:        time.Second,
		MaxRetries:     3,
	}

	if err := store.Enqueue(context.Background(), job); err != nil {
		t.Fatalf("enqueue first job: %v", err)
	}
	if err := store.Enqueue(context.Background(), cloneJob(job)); !errors.Is(err, ErrDuplicateJobID) {
		t.Fatalf("expected duplicate job id error, got %v", err)
	}

	other := cloneJob(job)
	other.ID = "job-2"
	if err := store.Enqueue(context.Background(), other); !errors.Is(err, ErrDuplicateKey) {
		t.Fatalf("expected duplicate idempotency key error, got %v", err)
	}
}

func TestMemoryStoreLeaseRecoverAndAck(t *testing.T) {
	store := NewMemoryStore()
	now := time.Now().UTC()
	job := &Job{
		ID:         "job-1",
		Queue:      "default",
		Type:       "demo",
		Payload:    []byte(`{}`),
		State:      JobStateReady,
		RunAt:      now,
		CreatedAt:  now,
		UpdatedAt:  now,
		Timeout:    time.Second,
		MaxRetries: 3,
	}
	if err := store.Enqueue(context.Background(), job); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	leases, err := store.LeaseJobs(context.Background(), []string{"default"}, "worker-1", now, 1, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("lease jobs: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("expected one lease, got %d", len(leases))
	}
	time.Sleep(15 * time.Millisecond)
	recovered, err := store.RecoverExpiredLeases(context.Background(), []string{"default"}, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("recover expired leases: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("expected one recovered lease, got %d", recovered)
	}
}

func TestWorkerRetriesThenSucceeds(t *testing.T) {
	store := NewMemoryStore()
	config := DefaultWorkerConfig("worker-1")
	config.PollInterval = 10 * time.Millisecond
	config.LeaseDuration = 50 * time.Millisecond
	config.HeartbeatInterval = 10 * time.Millisecond
	config.RetryPolicy.InitialBackoff = 10 * time.Millisecond
	config.RetryPolicy.MaxBackoff = 10 * time.Millisecond
	config.MaxInFlight = 10

	worker, err := NewWorker(store, config, slog.Default(), NopMetrics{})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	producer, err := NewProducer(store, DefaultProducerConfig())
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}

	var attempts atomic.Int64
	worker.Handle("flaky", func(ctx context.Context, job *Job) error {
		if attempts.Add(1) == 1 {
			return errors.New("temporary failure")
		}
		return nil
	})

	_, err = producer.Enqueue(context.Background(), EnqueueOptions{
		Queue:      "default",
		Type:       "flaky",
		RunAt:      time.Now().UTC(),
		MaxRetries: 3,
		Timeout:    time.Second,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if err := worker.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	if attempts.Load() < 2 {
		t.Fatalf("expected at least 2 attempts, got %d", attempts.Load())
	}
}

func TestMemoryStoreRenewAndCompletePaths(t *testing.T) {
	store := NewMemoryStore()
	now := time.Now().UTC()
	for _, job := range []*Job{
		{
			ID:         "job-success",
			Queue:      "default",
			Type:       "demo",
			Payload:    []byte(`{}`),
			State:      JobStateReady,
			RunAt:      now,
			CreatedAt:  now,
			UpdatedAt:  now,
			Timeout:    time.Second,
			MaxRetries: 1,
		},
		{
			ID:         "job-retry",
			Queue:      "default",
			Type:       "demo",
			Payload:    []byte(`{}`),
			State:      JobStateReady,
			RunAt:      now.Add(time.Millisecond),
			CreatedAt:  now,
			UpdatedAt:  now,
			Timeout:    time.Second,
			MaxRetries: 3,
		},
		{
			ID:         "job-dead",
			Queue:      "default",
			Type:       "demo",
			Payload:    []byte(`{}`),
			State:      JobStateReady,
			RunAt:      now.Add(2 * time.Millisecond),
			CreatedAt:  now,
			UpdatedAt:  now,
			Timeout:    time.Second,
			MaxRetries: 1,
		},
	} {
		if err := store.Enqueue(context.Background(), job); err != nil {
			t.Fatalf("enqueue %s: %v", job.ID, err)
		}
	}

	leases, err := store.LeaseJobs(context.Background(), []string{"default"}, "worker-1", now, 3, 10*time.Second)
	if err != nil {
		t.Fatalf("lease jobs: %v", err)
	}
	if len(leases) != 3 {
		t.Fatalf("expected 3 leases, got %d", len(leases))
	}

	if err := store.RenewLeases(context.Background(), []LeaseRenewal{{JobID: leases[0].Job.ID, LeaseID: leases[0].LeaseID}}, now.Add(time.Second), 10*time.Second); err != nil {
		t.Fatalf("renew leases: %v", err)
	}
	if err := store.RenewLeases(context.Background(), []LeaseRenewal{{JobID: "missing", LeaseID: "lease"}}, now, time.Second); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected job not found, got %v", err)
	}
	if err := store.RenewLease(context.Background(), leases[0].Job.ID, "wrong-lease", now, time.Second); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("expected lease conflict, got %v", err)
	}

	err = store.CompleteLeases(context.Background(), []LeaseCompletion{
		{
			JobID:      leases[0].Job.ID,
			LeaseID:    leases[0].LeaseID,
			FinishedAt: now.Add(2 * time.Second),
		},
		{
			JobID:      leases[1].Job.ID,
			LeaseID:    leases[1].LeaseID,
			FinishedAt: now.Add(2 * time.Second),
			RetryAt:    now.Add(3 * time.Second),
			Failure:    "temporary failure",
		},
		{
			JobID:      leases[2].Job.ID,
			LeaseID:    leases[2].LeaseID,
			FinishedAt: now.Add(2 * time.Second),
			Failure:    "permanent failure",
			Dead:       true,
		},
	})
	if err != nil {
		t.Fatalf("complete leases: %v", err)
	}

	if err := store.Ack(context.Background(), "missing", "lease", now); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected ack to report job not found, got %v", err)
	}
	if err := store.Fail(context.Background(), leases[0].Job.ID, leases[0].LeaseID, now, now, "late failure", false); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("expected fail to report lease conflict after completion, got %v", err)
	}

	stats, err := store.Stats(context.Background(), []string{"default"})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if len(stats) != 1 {
		t.Fatalf("expected one stats entry, got %d", len(stats))
	}
	if stats[0].Succeeded != 1 || stats[0].RetryWait != 1 || stats[0].Dead != 1 {
		t.Fatalf("unexpected stats after completion: %+v", stats[0])
	}
}

func TestMemoryStorePromotesRetryJobsAndRespectsLimit(t *testing.T) {
	store := NewMemoryStore()
	now := time.Now().UTC()
	for _, job := range []*Job{
		{
			ID:         "job-scheduled",
			Queue:      "default",
			Type:       "demo",
			Payload:    []byte(`{}`),
			State:      JobStateScheduled,
			RunAt:      now.Add(-1 * time.Second),
			CreatedAt:  now,
			UpdatedAt:  now,
			Timeout:    time.Second,
			MaxRetries: 1,
		},
		{
			ID:         "job-retry",
			Queue:      "default",
			Type:       "demo",
			Payload:    []byte(`{}`),
			State:      JobStateRetryWait,
			RunAt:      now.Add(-1 * time.Second),
			CreatedAt:  now,
			UpdatedAt:  now,
			Timeout:    time.Second,
			MaxRetries: 1,
		},
	} {
		if err := store.Enqueue(context.Background(), job); err != nil {
			t.Fatalf("enqueue %s: %v", job.ID, err)
		}
	}

	moved, err := store.PromoteDueJobs(context.Background(), []string{"default"}, now, 1)
	if err != nil {
		t.Fatalf("promote due jobs: %v", err)
	}
	if moved != 1 {
		t.Fatalf("expected one promoted job due to limit, got %d", moved)
	}

	stats, err := store.Stats(context.Background(), []string{"default"})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats[0].Ready != 1 {
		t.Fatalf("expected exactly one ready job after limited promote, got %+v", stats[0])
	}
}
