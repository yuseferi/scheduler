package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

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
