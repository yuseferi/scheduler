package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type recordingMetrics struct {
	mu        sync.Mutex
	leases    int
	successes int
	failures  int
	retries   int
}

func (m *recordingMetrics) RecordEnqueue(context.Context, *Job) {}

func (m *recordingMetrics) RecordLease(context.Context, *Job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.leases++
}

func (m *recordingMetrics) RecordSuccess(context.Context, *Job, time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.successes++
}

func (m *recordingMetrics) RecordFailure(context.Context, *Job, error, time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failures++
}

func (m *recordingMetrics) RecordRetry(context.Context, *Job, time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retries++
}

func TestWorkerDrainOnceMarksMissingHandlerJobsDead(t *testing.T) {
	store := NewMemoryStore()
	now := time.Now().UTC()
	if err := store.Enqueue(context.Background(), &Job{
		ID:         "job-1",
		Queue:      "default",
		Type:       "missing-handler",
		Payload:    []byte(`{}`),
		State:      JobStateReady,
		RunAt:      now,
		CreatedAt:  now,
		UpdatedAt:  now,
		Timeout:    time.Second,
		MaxRetries: 1,
	}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	worker, err := NewWorker(store, DefaultWorkerConfig("worker-1"), slog.New(slog.NewTextHandler(io.Discard, nil)), NopMetrics{})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	worker.now = func() time.Time { return now }

	if err := worker.drainOnce(context.Background()); err != nil {
		t.Fatalf("drain once: %v", err)
	}

	stats, err := store.Stats(context.Background(), []string{"default"})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats[0].Dead != 1 {
		t.Fatalf("expected missing handler job to be dead-lettered, got %+v", stats[0])
	}
}

func TestWorkerFlushCompletionsRecordsMetrics(t *testing.T) {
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
			RunAt:      now,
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
			RunAt:      now,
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

	leases, err := store.LeaseJobs(context.Background(), []string{"default"}, "worker-1", now, 3, time.Second)
	if err != nil {
		t.Fatalf("lease jobs: %v", err)
	}

	metrics := &recordingMetrics{}
	cfg := DefaultWorkerConfig("worker-1")
	cfg.RetryPolicy.InitialBackoff = time.Second
	cfg.RetryPolicy.MaxBackoff = time.Second

	worker, err := NewWorker(store, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}

	results := []leaseResult{
		{
			lease:    leases[0],
			started:  now,
			finished: now.Add(100 * time.Millisecond),
		},
		{
			lease:    leases[1],
			err:      errors.New("temporary failure"),
			started:  now,
			finished: now.Add(200 * time.Millisecond),
		},
		{
			lease:    leases[2],
			err:      errors.New("permanent failure"),
			started:  now,
			finished: now.Add(300 * time.Millisecond),
		},
	}
	leases[2].Job.Attempts = leases[2].Job.MaxRetries

	if err := worker.flushCompletions(context.Background(), results); err != nil {
		t.Fatalf("flush completions: %v", err)
	}
	if err := worker.flushCompletions(context.Background(), nil); err != nil {
		t.Fatalf("flush empty completions: %v", err)
	}

	if metrics.successes != 1 || metrics.failures != 2 || metrics.retries != 1 {
		t.Fatalf("unexpected metrics counts: %+v", metrics)
	}

	stats, err := store.Stats(context.Background(), []string{"default"})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats[0].Succeeded != 1 || stats[0].RetryWait != 1 || stats[0].Dead != 1 {
		t.Fatalf("unexpected stats after flush: %+v", stats[0])
	}
}

func TestWorkerCollectPendingCompletionsDrainsChannel(t *testing.T) {
	worker := &Worker{completions: make(chan leaseResult, 2)}
	worker.completions <- leaseResult{}
	worker.completions <- leaseResult{}

	pending := worker.collectPendingCompletions(nil)
	if len(pending) != 2 {
		t.Fatalf("expected 2 pending completions, got %d", len(pending))
	}
}
