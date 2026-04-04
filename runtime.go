package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics receives worker lifecycle events for observability integrations.
type Metrics interface {
	// RecordEnqueue reports that a job was created.
	RecordEnqueue(context.Context, *Job)
	// RecordLease reports that a worker leased a job for execution.
	RecordLease(context.Context, *Job)
	// RecordSuccess reports a successful job completion and execution latency.
	RecordSuccess(context.Context, *Job, time.Duration)
	// RecordFailure reports a failed job completion and execution latency.
	RecordFailure(context.Context, *Job, error, time.Duration)
	// RecordRetry reports that a failed job was scheduled for another attempt.
	RecordRetry(context.Context, *Job, time.Duration)
}

// NopMetrics discards all metric events.
type NopMetrics struct{}

// RecordEnqueue implements Metrics and discards the event.
func (NopMetrics) RecordEnqueue(context.Context, *Job) {}

// RecordLease implements Metrics and discards the event.
func (NopMetrics) RecordLease(context.Context, *Job) {}

// RecordSuccess implements Metrics and discards the event.
func (NopMetrics) RecordSuccess(context.Context, *Job, time.Duration) {}

// RecordFailure implements Metrics and discards the event.
func (NopMetrics) RecordFailure(context.Context, *Job, error, time.Duration) {}

// RecordRetry implements Metrics and discards the event.
func (NopMetrics) RecordRetry(context.Context, *Job, time.Duration) {}

// Worker executes leased jobs from a scheduler store using registered handlers.
type Worker struct {
	store    Store
	config   WorkerConfig
	handlers map[string]Handler
	logger   *slog.Logger
	metrics  Metrics
	now      func() time.Time

	leaseMu     sync.Mutex
	active      map[string]*Lease
	completions chan leaseResult
	inFlight    atomic.Int64
	wg          sync.WaitGroup
}

type leaseResult struct {
	lease    *Lease
	err      error
	started  time.Time
	finished time.Time
}

// NewWorker creates a Worker using the provided store, configuration, logger, and metrics sink.
func NewWorker(store Store, config WorkerConfig, logger *slog.Logger, metrics Metrics) (*Worker, error) {
	if store == nil {
		return nil, errors.New("store is required")
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	if metrics == nil {
		metrics = NopMetrics{}
	}
	return &Worker{
		store:    store,
		config:   config,
		handlers: make(map[string]Handler),
		logger:   logger,
		metrics:  metrics,
		now:      time.Now,
		active:   make(map[string]*Lease),
	}, nil
}

// Handle registers a handler for a job type.
func (w *Worker) Handle(jobType string, handler Handler) {
	w.handlers[jobType] = handler
}

// Start runs the worker loop until the context is canceled.
func (w *Worker) Start(ctx context.Context) error {
	w.completions = make(chan leaseResult, w.config.MaxInFlight*2)
	pollTicker := time.NewTicker(w.config.PollInterval)
	heartbeatTicker := time.NewTicker(w.config.HeartbeatInterval)
	defer pollTicker.Stop()
	defer heartbeatTicker.Stop()

	if err := w.drainOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
		w.logger.Error("worker cycle failed", "worker_id", w.config.WorkerID, "error", err)
	}

	pending := make([]leaseResult, 0, w.config.BatchSize)
	for {
		select {
		case <-ctx.Done():
			w.wg.Wait()
			pending = w.collectPendingCompletions(pending)
			if err := w.flushCompletions(context.Background(), pending); err != nil {
				w.logger.Error("flush completions on shutdown failed", "worker_id", w.config.WorkerID, "error", err)
			}
			return nil
		case result := <-w.completions:
			pending = append(pending, result)
			if len(pending) >= w.config.BatchSize {
				if err := w.flushCompletions(ctx, pending); err != nil && !errors.Is(err, context.Canceled) {
					w.logger.Error("flush completions failed", "worker_id", w.config.WorkerID, "error", err)
				}
				pending = pending[:0]
			}
		case <-heartbeatTicker.C:
			pending = w.collectPendingCompletions(pending)
			if err := w.flushCompletions(ctx, pending); err != nil && !errors.Is(err, context.Canceled) {
				w.logger.Error("flush completions failed", "worker_id", w.config.WorkerID, "error", err)
			}
			pending = pending[:0]
			if err := w.renewActiveLeases(ctx); err != nil && !errors.Is(err, context.Canceled) {
				w.logger.Error("renew leases failed", "worker_id", w.config.WorkerID, "error", err)
			}
		case <-pollTicker.C:
			pending = w.collectPendingCompletions(pending)
			if err := w.flushCompletions(ctx, pending); err != nil && !errors.Is(err, context.Canceled) {
				w.logger.Error("flush completions failed", "worker_id", w.config.WorkerID, "error", err)
			}
			pending = pending[:0]
			if err := w.drainOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
				w.logger.Error("worker cycle failed", "worker_id", w.config.WorkerID, "error", err)
			}
		}
	}
}

func (w *Worker) collectPendingCompletions(pending []leaseResult) []leaseResult {
	for {
		select {
		case result := <-w.completions:
			pending = append(pending, result)
		default:
			return pending
		}
	}
}

func (w *Worker) drainOnce(ctx context.Context) error {
	now := w.now().UTC()
	if _, err := w.store.PromoteDueJobs(ctx, w.config.Queues, now, w.config.BatchSize*w.config.Concurrency); err != nil {
		return err
	}
	if _, err := w.store.RecoverExpiredLeases(ctx, w.config.Queues, now, w.config.BatchSize*w.config.Concurrency); err != nil {
		return err
	}

	available := w.config.MaxInFlight - int(w.inFlight.Load())
	if available <= 0 {
		return nil
	}
	batch := min(w.config.BatchSize*w.config.QueueBuffer, available)
	leases, err := w.store.LeaseJobs(ctx, w.config.Queues, w.config.WorkerID, now, batch, w.config.LeaseDuration)
	if err != nil {
		return err
	}
	for _, lease := range leases {
		handler := w.handlers[lease.Job.Type]
		if handler == nil {
			_ = w.store.Fail(ctx, lease.Job.ID, lease.LeaseID, now, now, ErrHandlerNotFound.Error(), true)
			continue
		}
		w.inFlight.Add(1)
		w.wg.Add(1)
		w.addActiveLease(lease)
		w.metrics.RecordLease(ctx, lease.Job)
		go w.runLease(ctx, lease, handler)
	}
	return nil
}

func (w *Worker) runLease(parent context.Context, lease *Lease, handler Handler) {
	defer w.wg.Done()
	defer w.inFlight.Add(-1)

	start := w.now().UTC()
	jobCtx, cancel := context.WithTimeout(parent, lease.Job.Timeout)
	defer cancel()
	err := handler(jobCtx, cloneJob(lease.Job))
	finished := w.now().UTC()
	w.removeActiveLease(lease.Job.ID)

	select {
	case w.completions <- leaseResult{lease: lease, err: err, started: start, finished: finished}:
	case <-parent.Done():
	}
}

func (w *Worker) addActiveLease(lease *Lease) {
	w.leaseMu.Lock()
	defer w.leaseMu.Unlock()
	w.active[lease.Job.ID] = lease
}

func (w *Worker) removeActiveLease(jobID string) {
	w.leaseMu.Lock()
	defer w.leaseMu.Unlock()
	delete(w.active, jobID)
}

func (w *Worker) renewActiveLeases(ctx context.Context) error {
	w.leaseMu.Lock()
	renewals := make([]LeaseRenewal, 0, len(w.active))
	for _, lease := range w.active {
		renewals = append(renewals, LeaseRenewal{
			JobID:   lease.Job.ID,
			LeaseID: lease.LeaseID,
		})
	}
	w.leaseMu.Unlock()
	if len(renewals) == 0 {
		return nil
	}
	return w.store.RenewLeases(ctx, renewals, w.now().UTC(), w.config.LeaseDuration)
}

func (w *Worker) flushCompletions(ctx context.Context, results []leaseResult) error {
	if len(results) == 0 {
		return nil
	}
	completions := make([]LeaseCompletion, 0, len(results))
	for _, result := range results {
		completion := LeaseCompletion{
			JobID:      result.lease.Job.ID,
			LeaseID:    result.lease.LeaseID,
			FinishedAt: result.finished,
		}
		if result.err != nil {
			completion.Failure = result.err.Error()
			completion.RetryAt = result.finished.Add(w.config.RetryPolicy.Backoff(result.lease.Job.Attempts + 1))
			completion.Dead = result.lease.Job.Attempts >= result.lease.Job.MaxRetries
		}
		completions = append(completions, completion)
	}
	if err := w.store.CompleteLeases(ctx, completions); err != nil {
		return err
	}
	for _, result := range results {
		if result.err == nil {
			w.metrics.RecordSuccess(ctx, result.lease.Job, result.finished.Sub(result.started))
			w.logger.Info("job succeeded", "job_id", result.lease.Job.ID, "queue", result.lease.Job.Queue, "type", result.lease.Job.Type, "attempt", result.lease.Job.Attempts)
			continue
		}
		w.metrics.RecordFailure(ctx, result.lease.Job, result.err, result.finished.Sub(result.started))
		if result.lease.Job.Attempts >= result.lease.Job.MaxRetries {
			w.logger.Error("job moved to dead letter", "job_id", result.lease.Job.ID, "queue", result.lease.Job.Queue, "type", result.lease.Job.Type, "attempt", result.lease.Job.Attempts+1, "error", result.err)
			continue
		}
		retryAt := result.finished.Add(w.config.RetryPolicy.Backoff(result.lease.Job.Attempts + 1))
		w.metrics.RecordRetry(ctx, result.lease.Job, retryAt.Sub(result.finished))
		w.logger.Warn("job scheduled for retry", "job_id", result.lease.Job.ID, "queue", result.lease.Job.Queue, "type", result.lease.Job.Type, "attempt", result.lease.Job.Attempts+1, "retry_at", retryAt, "error", result.err)
	}
	return nil
}
