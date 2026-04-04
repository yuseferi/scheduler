package scheduler

import (
	"context"
	"time"
)

// Producer creates jobs in the configured scheduler store.
type Producer struct {
	store  Store
	config ProducerConfig
	now    func() time.Time
	idgen  func() string
}

// NewProducer creates a Producer using the provided store and configuration.
func NewProducer(store Store, config ProducerConfig) (*Producer, error) {
	if store == nil {
		return nil, ErrStoreRequired
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Producer{
		store:  store,
		config: config,
		now:    time.Now,
		idgen:  defaultID,
	}, nil
}

// Enqueue creates and persists a new delayed job using the provided options.
func (p *Producer) Enqueue(ctx context.Context, opts EnqueueOptions) (*Job, error) {
	now := p.now().UTC()
	if opts.Queue == "" {
		opts.Queue = p.config.DefaultQueue
	}
	if opts.MaxRetries == 0 {
		opts.MaxRetries = p.config.DefaultMaxRetries
	}
	if opts.Timeout == 0 {
		opts.Timeout = p.config.DefaultTimeout
	}
	if opts.ID == "" {
		opts.ID = p.idgen()
	}
	if err := opts.Validate(now); err != nil {
		return nil, err
	}
	job := &Job{
		ID:             opts.ID,
		Queue:          opts.Queue,
		Type:           opts.Type,
		Payload:        append([]byte(nil), opts.Payload...),
		Metadata:       opts.Metadata,
		IdempotencyKey: opts.IdempotencyKey,
		State:          JobStateScheduled,
		RunAt:          opts.RunAt.UTC(),
		CreatedAt:      now,
		UpdatedAt:      now,
		Timeout:        opts.Timeout,
		Attempts:       0,
		MaxRetries:     opts.MaxRetries,
	}
	if !job.RunAt.After(now) {
		job.State = JobStateReady
	}
	if err := p.store.Enqueue(ctx, job); err != nil {
		return nil, err
	}
	return cloneJob(job), nil
}
