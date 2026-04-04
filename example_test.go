package scheduler_test

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuseferi/scheduler"
)

func TestWorkerProcessesDelayedJob(t *testing.T) {
	store := scheduler.NewMemoryStore()
	producer, err := scheduler.NewProducer(store, scheduler.DefaultProducerConfig())
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}
	worker, err := scheduler.NewWorker(store, scheduler.DefaultWorkerConfig("worker-1"), slog.Default(), scheduler.NopMetrics{})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}

	var processed atomic.Int64
	worker.Handle("email.send", func(ctx context.Context, job *scheduler.Job) error {
		processed.Add(1)
		return nil
	})

	_, err = producer.Enqueue(context.Background(), scheduler.EnqueueOptions{
		Queue:      "default",
		Type:       "email.send",
		Payload:    []byte(`{"to":"team@example.com"}`),
		RunAt:      time.Now().Add(50 * time.Millisecond),
		MaxRetries: 3,
		Timeout:    time.Second,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := worker.Start(ctx); err != nil {
		t.Fatalf("start worker: %v", err)
	}
	if processed.Load() != 1 {
		t.Fatalf("expected 1 processed job, got %d", processed.Load())
	}
}
