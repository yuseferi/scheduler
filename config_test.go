package scheduler

import (
	"testing"
	"time"
)

func TestDefaultConfigsValidate(t *testing.T) {
	if err := DefaultProducerConfig().Validate(); err != nil {
		t.Fatalf("producer config should validate: %v", err)
	}
	if err := DefaultWorkerConfig("worker-1").Validate(); err != nil {
		t.Fatalf("worker config should validate: %v", err)
	}
}

func TestWorkerConfigValidateRejectsBadValues(t *testing.T) {
	cfg := DefaultWorkerConfig("worker-1")
	cfg.MaxInFlight = 1
	cfg.Concurrency = 2
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error when max in flight is less than concurrency")
	}
}

func TestProducerConfigValidateRejectsBadValues(t *testing.T) {
	tests := []struct {
		name   string
		config ProducerConfig
	}{
		{
			name: "missing default queue",
			config: ProducerConfig{
				DefaultMaxRetries: 1,
				DefaultTimeout:    time.Second,
				DefaultRetryPolicy: RetryPolicy{
					MaxRetries:     1,
					InitialBackoff: time.Second,
					MaxBackoff:     time.Second,
					Multiplier:     1,
				},
			},
		},
		{
			name: "negative retries",
			config: ProducerConfig{
				DefaultQueue:      "default",
				DefaultMaxRetries: -1,
				DefaultTimeout:    time.Second,
				DefaultRetryPolicy: RetryPolicy{
					MaxRetries:     1,
					InitialBackoff: time.Second,
					MaxBackoff:     time.Second,
					Multiplier:     1,
				},
			},
		},
		{
			name: "negative timeout",
			config: ProducerConfig{
				DefaultQueue:      "default",
				DefaultMaxRetries: 1,
				DefaultTimeout:    -1 * time.Second,
				DefaultRetryPolicy: RetryPolicy{
					MaxRetries:     1,
					InitialBackoff: time.Second,
					MaxBackoff:     time.Second,
					Multiplier:     1,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.config.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestWorkerConfigValidateRejectsEveryRequiredField(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*WorkerConfig)
	}{
		{name: "missing worker id", mutate: func(cfg *WorkerConfig) { cfg.WorkerID = "" }},
		{name: "missing queues", mutate: func(cfg *WorkerConfig) { cfg.Queues = nil }},
		{name: "non-positive concurrency", mutate: func(cfg *WorkerConfig) { cfg.Concurrency = 0 }},
		{name: "non-positive batch size", mutate: func(cfg *WorkerConfig) { cfg.BatchSize = 0 }},
		{name: "non-positive queue buffer", mutate: func(cfg *WorkerConfig) { cfg.QueueBuffer = 0 }},
		{name: "non-positive poll interval", mutate: func(cfg *WorkerConfig) { cfg.PollInterval = 0 }},
		{name: "non-positive lease duration", mutate: func(cfg *WorkerConfig) { cfg.LeaseDuration = 0 }},
		{name: "non-positive heartbeat interval", mutate: func(cfg *WorkerConfig) { cfg.HeartbeatInterval = 0 }},
		{name: "non-positive max in flight", mutate: func(cfg *WorkerConfig) { cfg.MaxInFlight = 0 }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := DefaultWorkerConfig("worker-1")
			tt.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestRetryPolicyBackoffCapsAtMax(t *testing.T) {
	policy := RetryPolicy{
		MaxRetries:     5,
		InitialBackoff: time.Second,
		MaxBackoff:     3 * time.Second,
		Multiplier:     2,
	}

	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 0, want: time.Second},
		{attempt: 1, want: time.Second},
		{attempt: 2, want: 2 * time.Second},
		{attempt: 3, want: 3 * time.Second},
		{attempt: 10, want: 3 * time.Second},
	}

	for _, tt := range tests {
		if got := policy.Backoff(tt.attempt); got != tt.want {
			t.Fatalf("attempt %d: expected %s, got %s", tt.attempt, tt.want, got)
		}
	}
}

func TestEnqueueOptionsValidate(t *testing.T) {
	now := time.Now().UTC()
	valid := EnqueueOptions{
		Queue:      "default",
		Type:       "email.send",
		RunAt:      now.Add(time.Second),
		MaxRetries: 1,
		Timeout:    time.Second,
	}
	if err := valid.Validate(now); err != nil {
		t.Fatalf("expected valid options: %v", err)
	}

	invalid := valid
	invalid.Queue = ""
	if err := invalid.Validate(now); err == nil {
		t.Fatal("expected queue validation error")
	}
}
