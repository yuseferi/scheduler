package scheduler

import (
	"context"
	"testing"
	"time"
)

func TestNewProducerRequiresStore(t *testing.T) {
	if _, err := NewProducer(nil, DefaultProducerConfig()); err != ErrStoreRequired {
		t.Fatalf("expected ErrStoreRequired, got %v", err)
	}
}

func TestProducerEnqueueAppliesDefaults(t *testing.T) {
	store := NewMemoryStore()
	producer, err := NewProducer(store, DefaultProducerConfig())
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}

	job, err := producer.Enqueue(context.Background(), EnqueueOptions{
		Type:  "email.send",
		RunAt: time.Now().Add(time.Second),
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	if job.Queue != "default" {
		t.Fatalf("expected default queue, got %q", job.Queue)
	}
	if job.MaxRetries != DefaultProducerConfig().DefaultMaxRetries {
		t.Fatalf("expected default max retries, got %d", job.MaxRetries)
	}
	if job.Timeout != DefaultProducerConfig().DefaultTimeout {
		t.Fatalf("expected default timeout, got %s", job.Timeout)
	}
}

func TestProducerEnqueueCreatesReadyJobWhenRunAtIsNow(t *testing.T) {
	store := NewMemoryStore()
	producer, err := NewProducer(store, DefaultProducerConfig())
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}

	job, err := producer.Enqueue(context.Background(), EnqueueOptions{
		Queue: "default",
		Type:  "email.send",
		RunAt: time.Now(),
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if job.State != JobStateReady {
		t.Fatalf("expected ready state, got %s", job.State)
	}
}
