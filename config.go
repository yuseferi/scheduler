package scheduler

import (
	"errors"
	"time"
)

// ProducerConfig configures default values applied by a Producer when enqueueing jobs.
type ProducerConfig struct {
	DefaultQueue       string
	DefaultMaxRetries  int
	DefaultTimeout     time.Duration
	DefaultRetryPolicy RetryPolicy
}

// DefaultProducerConfig returns a production-friendly default producer configuration.
func DefaultProducerConfig() ProducerConfig {
	return ProducerConfig{
		DefaultQueue:      "default",
		DefaultMaxRetries: 3,
		DefaultTimeout:    30 * time.Second,
		DefaultRetryPolicy: RetryPolicy{
			MaxRetries:     3,
			InitialBackoff: 1 * time.Second,
			MaxBackoff:     1 * time.Minute,
			Multiplier:     2,
		},
	}
}

// Validate verifies that the producer configuration is internally consistent.
func (c ProducerConfig) Validate() error {
	if c.DefaultQueue == "" {
		return errors.New("default queue is required")
	}
	if c.DefaultMaxRetries < 0 {
		return errors.New("default max retries must be >= 0")
	}
	if c.DefaultTimeout < 0 {
		return errors.New("default timeout must be >= 0")
	}
	return c.DefaultRetryPolicy.Validate()
}

// WorkerConfig controls worker batching, concurrency, polling, leasing, and retries.
type WorkerConfig struct {
	WorkerID          string
	Queues            []string
	Concurrency       int
	BatchSize         int
	QueueBuffer       int
	PollInterval      time.Duration
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	MaxInFlight       int
	RetryPolicy       RetryPolicy
}

// DefaultWorkerConfig returns a worker configuration with balanced defaults for general use.
func DefaultWorkerConfig(workerID string) WorkerConfig {
	return WorkerConfig{
		WorkerID:          workerID,
		Queues:            []string{"default"},
		Concurrency:       10,
		BatchSize:         50,
		QueueBuffer:       2,
		PollInterval:      250 * time.Millisecond,
		LeaseDuration:     30 * time.Second,
		HeartbeatInterval: 10 * time.Second,
		MaxInFlight:       100,
		RetryPolicy: RetryPolicy{
			MaxRetries:     3,
			InitialBackoff: 1 * time.Second,
			MaxBackoff:     1 * time.Minute,
			Multiplier:     2,
		},
	}
}

// Validate verifies that the worker configuration is internally consistent.
func (c WorkerConfig) Validate() error {
	if c.WorkerID == "" {
		return errors.New("worker id is required")
	}
	if len(c.Queues) == 0 {
		return errors.New("at least one queue is required")
	}
	if c.Concurrency <= 0 {
		return errors.New("concurrency must be > 0")
	}
	if c.BatchSize <= 0 {
		return errors.New("batch size must be > 0")
	}
	if c.QueueBuffer <= 0 {
		return errors.New("queue buffer must be > 0")
	}
	if c.PollInterval <= 0 {
		return errors.New("poll interval must be > 0")
	}
	if c.LeaseDuration <= 0 {
		return errors.New("lease duration must be > 0")
	}
	if c.HeartbeatInterval <= 0 {
		return errors.New("heartbeat interval must be > 0")
	}
	if c.MaxInFlight <= 0 {
		return errors.New("max in flight must be > 0")
	}
	if c.MaxInFlight < c.Concurrency {
		return errors.New("max in flight must be >= concurrency")
	}
	return c.RetryPolicy.Validate()
}
