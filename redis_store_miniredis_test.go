package scheduler

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	miniredis "github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRedisStoreWithMiniRedisLifecycle(t *testing.T) {
	store, cleanup := newMiniRedisStore(t, "mini-lifecycle")
	defer cleanup()

	ctx := context.Background()
	now := time.Now().UTC()
	job := &Job{
		ID:             "job-1",
		Queue:          "default",
		Type:           "email.send",
		Payload:        []byte(`{"ok":true}`),
		Metadata:       map[string]string{"env": "test"},
		IdempotencyKey: "idem-1",
		State:          JobStateScheduled,
		RunAt:          now.Add(10 * time.Millisecond),
		CreatedAt:      now,
		UpdatedAt:      now,
		Timeout:        time.Second,
		MaxRetries:     3,
	}

	if err := store.Enqueue(ctx, job); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if _, err := store.QueueTopology(ctx, "default"); err != nil {
		t.Fatalf("queue topology: %v", err)
	}
	loaded, err := store.loadJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("load job: %v", err)
	}
	if loaded.QueueVersion != 1 {
		t.Fatalf("expected default queue version 1, got %d", loaded.QueueVersion)
	}
	if _, err := store.loadJobs(ctx, []string{job.ID}); err != nil {
		t.Fatalf("load jobs: %v", err)
	}

	moved, err := store.PromoteDueJobs(ctx, []string{"default"}, now.Add(20*time.Millisecond), 10)
	if err != nil {
		t.Fatalf("promote due jobs: %v", err)
	}
	if moved != 1 {
		t.Fatalf("expected 1 promoted job, got %d", moved)
	}

	leases, err := store.LeaseJobs(ctx, []string{"default"}, "worker-1", now.Add(20*time.Millisecond), 1, time.Second)
	if err != nil {
		t.Fatalf("lease jobs: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("expected 1 lease, got %d", len(leases))
	}
	if err := store.RenewLeases(ctx, nil, now, time.Second); err != nil {
		t.Fatalf("renew empty leases: %v", err)
	}
	if err := store.RenewLease(ctx, leases[0].Job.ID, leases[0].LeaseID, now.Add(30*time.Millisecond), 2*time.Second); err != nil {
		t.Fatalf("renew lease: %v", err)
	}
	if err := store.Ack(ctx, leases[0].Job.ID, leases[0].LeaseID, now.Add(40*time.Millisecond)); err != nil {
		t.Fatalf("ack: %v", err)
	}

	stats, err := store.Stats(ctx, []string{"default"})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if len(stats) != 1 || stats[0].Scheduled != 0 || stats[0].Ready != 0 || stats[0].Leased != 0 || stats[0].RetryWait != 0 {
		t.Fatalf("unexpected stats after ack: %+v", stats)
	}
	loaded, err = store.loadJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("load acknowledged job: %v", err)
	}
	if loaded.State != JobStateSucceeded {
		t.Fatalf("expected succeeded state, got %s", loaded.State)
	}
}

func TestRedisStoreWithMiniRedisRetryDeadAndRecover(t *testing.T) {
	store, cleanup := newMiniRedisStore(t, "mini-retry")
	defer cleanup()

	ctx := context.Background()
	now := time.Now().UTC()
	jobs := []*Job{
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
		{
			ID:         "job-expired",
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
	}

	for _, job := range jobs {
		if err := store.Enqueue(ctx, job); err != nil {
			t.Fatalf("enqueue %s: %v", job.ID, err)
		}
	}

	leases, err := store.LeaseJobs(ctx, []string{"default"}, "worker-1", now, 3, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("lease jobs: %v", err)
	}
	if len(leases) != 3 {
		t.Fatalf("expected 3 leases, got %d", len(leases))
	}

	leaseByJobID := make(map[string]*Lease, len(leases))
	for _, lease := range leases {
		leaseByJobID[lease.Job.ID] = lease
	}

	if err := store.Fail(ctx, leaseByJobID["job-retry"].Job.ID, leaseByJobID["job-retry"].LeaseID, now.Add(20*time.Millisecond), now.Add(time.Second), "temporary", false); err != nil {
		t.Fatalf("fail retry job: %v", err)
	}
	if err := store.Fail(ctx, leaseByJobID["job-dead"].Job.ID, leaseByJobID["job-dead"].LeaseID, now.Add(20*time.Millisecond), now.Add(time.Second), "permanent", true); err != nil {
		t.Fatalf("fail dead job: %v", err)
	}

	recovered, err := store.RecoverExpiredLeases(ctx, []string{"default"}, now.Add(50*time.Millisecond), 10)
	if err != nil {
		t.Fatalf("recover expired leases: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("expected 1 recovered lease, got %d", recovered)
	}

	stats, err := store.Stats(ctx, []string{"default"})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats[0].RetryWait != 1 || stats[0].Ready != 1 || stats[0].Leased != 0 || stats[0].Scheduled != 0 {
		t.Fatalf("unexpected stats after retry/dead/recover: %+v", stats[0])
	}
	deadJob, err := store.loadJob(ctx, "job-dead")
	if err != nil {
		t.Fatalf("load dead job: %v", err)
	}
	if deadJob.State != JobStateDead {
		t.Fatalf("expected dead state, got %s", deadJob.State)
	}
}

func TestRedisStoreWithMiniRedisTopologyAndErrorPaths(t *testing.T) {
	store, cleanup := newMiniRedisStore(t, "mini-topology")
	defer cleanup()

	ctx := context.Background()
	if err := store.ConfigureQueue(ctx, "default",
		QueueVersionConfig{Version: 2, Partitions: 4},
		[]QueueVersionConfig{{Version: 1, Partitions: 2}},
	); err != nil {
		t.Fatalf("configure queue: %v", err)
	}

	topology, err := store.QueueTopology(ctx, "default")
	if err != nil {
		t.Fatalf("queue topology: %v", err)
	}
	if topology.Active.Version != 2 || len(topology.Draining) != 1 {
		t.Fatalf("unexpected topology: %+v", topology)
	}

	if _, err := store.PromoteQueueVersion(ctx, "default", QueueVersionConfig{Version: 2, Partitions: 8}); err == nil {
		t.Fatal("expected version promotion error")
	}
	if _, err := store.CompleteDrainingVersion(ctx, "default", 99); err == nil {
		t.Fatal("expected missing draining version error")
	}
	if _, err := store.loadJob(ctx, "missing"); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected job not found, got %v", err)
	}
	if _, err := store.loadJobs(ctx, []string{"missing"}); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected loadJobs job not found, got %v", err)
	}
	if _, err := store.loadQueueVersion(ctx, "default", 99); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected loadQueueVersion job not found, got %v", err)
	}

	if err := store.client.SAdd(ctx, store.queueDrainingKey("default"), "bad").Err(); err != nil {
		t.Fatalf("seed bad draining member: %v", err)
	}
	if _, err := store.QueueTopology(ctx, "default"); err == nil {
		t.Fatal("expected topology parsing error for invalid draining version")
	}
}

func newMiniRedisStore(t *testing.T, prefix string) (*RedisStore, func()) {
	t.Helper()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client, fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano()))
	return store, func() {
		_ = client.Close()
		server.Close()
	}
}
