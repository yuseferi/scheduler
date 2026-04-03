package scheduler

import (
	"context"
	"fmt"
	"os/exec"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisStoreLifecycle(t *testing.T) {
	addr, cleanup := startRedis(t)
	defer cleanup()

	client := redis.NewClient(&redis.Options{Addr: addr})
	store := NewRedisStore(client, "test-scheduler")

	now := time.Now().UTC()
	job := &Job{
		ID:         "job-redis-1",
		Queue:      "default",
		Type:       "demo",
		Payload:    []byte(`{}`),
		State:      JobStateScheduled,
		RunAt:      now.Add(10 * time.Millisecond),
		CreatedAt:  now,
		UpdatedAt:  now,
		Timeout:    time.Second,
		MaxRetries: 2,
	}
	if err := store.Enqueue(context.Background(), job); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	if _, err := store.PromoteDueJobs(context.Background(), []string{"default"}, time.Now().UTC(), 10); err != nil {
		t.Fatalf("promote: %v", err)
	}
	leases, err := store.LeaseJobs(context.Background(), []string{"default"}, "worker-1", time.Now().UTC(), 1, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("expected 1 lease, got %d", len(leases))
	}
	if err := store.Ack(context.Background(), job.ID, leases[0].LeaseID, time.Now().UTC()); err != nil {
		t.Fatalf("ack: %v", err)
	}
}

func TestRedisStoreLeasesBatchOfJobs(t *testing.T) {
	addr, cleanup := startRedis(t)
	defer cleanup()

	client := redis.NewClient(&redis.Options{Addr: addr})
	store := NewRedisStore(client, "test-scheduler-batch")

	now := time.Now().UTC()
	for i := 0; i < 3; i++ {
		job := &Job{
			ID:         fmt.Sprintf("job-batch-%d", i),
			Queue:      "default",
			Type:       "demo",
			Payload:    []byte(`{}`),
			State:      JobStateReady,
			RunAt:      now,
			CreatedAt:  now,
			UpdatedAt:  now,
			Timeout:    time.Second,
			MaxRetries: 2,
		}
		if err := store.Enqueue(context.Background(), job); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}

	leases, err := store.LeaseJobs(context.Background(), []string{"default"}, "worker-1", now, 2, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("lease batch: %v", err)
	}
	if len(leases) != 2 {
		t.Fatalf("expected 2 leased jobs, got %d", len(leases))
	}

	stats, err := store.Stats(context.Background(), []string{"default"})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if len(stats) != 1 {
		t.Fatalf("expected one stats item, got %d", len(stats))
	}
	if stats[0].Ready != 1 || stats[0].Leased != 2 {
		t.Fatalf("expected ready=1 leased=2, got ready=%d leased=%d", stats[0].Ready, stats[0].Leased)
	}
}

func TestRedisStoreSupportsActiveAndDrainingVersions(t *testing.T) {
	addr, cleanup := startRedis(t)
	defer cleanup()

	client := redis.NewClient(&redis.Options{Addr: addr})
	store := NewRedisStoreWithConfig(client, RedisConfig{
		Prefix:        "test-scheduler-topology",
		Partitions:    2,
		ActiveVersion: 1,
	})

	if err := store.ConfigureQueue(context.Background(), "default",
		QueueVersionConfig{Version: 2, Partitions: 4},
		[]QueueVersionConfig{{Version: 1, Partitions: 2}},
	); err != nil {
		t.Fatalf("configure queue: %v", err)
	}

	now := time.Now().UTC()
	oldJob := &Job{
		ID:           "job-old",
		Queue:        "default",
		QueueVersion: 1,
		Partition:    0,
		Type:         "demo",
		Payload:      []byte(`{}`),
		State:        JobStateReady,
		RunAt:        now,
		CreatedAt:    now,
		UpdatedAt:    now,
		Timeout:      time.Second,
		MaxRetries:   2,
	}
	if err := store.Enqueue(context.Background(), oldJob); err != nil {
		t.Fatalf("enqueue old: %v", err)
	}
	if oldJob.QueueVersion != 2 {
		t.Fatalf("expected enqueue to rewrite to active version 2, got %d", oldJob.QueueVersion)
	}

	legacyJob := &Job{
		ID:           "job-legacy",
		Queue:        "default",
		QueueVersion: 1,
		Partition:    1,
		Type:         "demo",
		Payload:      []byte(`{}`),
		State:        JobStateReady,
		RunAt:        now,
		CreatedAt:    now,
		UpdatedAt:    now,
		Timeout:      time.Second,
		MaxRetries:   2,
	}
	if err := seedRedisJobForVersion(context.Background(), store, legacyJob); err != nil {
		t.Fatalf("seed legacy: %v", err)
	}

	leases, err := store.LeaseJobs(context.Background(), []string{"default"}, "worker-1", now, 10, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("lease across versions: %v", err)
	}
	if len(leases) != 2 {
		t.Fatalf("expected 2 leases across active and draining versions, got %d", len(leases))
	}
}

func TestRedisStorePromoteAndCompleteQueueVersion(t *testing.T) {
	addr, cleanup := startRedis(t)
	defer cleanup()

	client := redis.NewClient(&redis.Options{Addr: addr})
	store := NewRedisStoreWithConfig(client, RedisConfig{
		Prefix:        "test-scheduler-migrate",
		Partitions:    2,
		ActiveVersion: 1,
	})

	topology, err := store.PromoteQueueVersion(context.Background(), "default", QueueVersionConfig{
		Version:    2,
		Partitions: 4,
	})
	if err != nil {
		t.Fatalf("promote queue version: %v", err)
	}
	if topology.Active.Version != 2 {
		t.Fatalf("expected active version 2, got %d", topology.Active.Version)
	}
	if len(topology.Draining) != 1 || topology.Draining[0].Version != 1 {
		t.Fatalf("expected draining version [1], got %+v", topology.DrainingVersionNumbers())
	}

	topology, err = store.CompleteDrainingVersion(context.Background(), "default", 1)
	if err != nil {
		t.Fatalf("complete draining version: %v", err)
	}
	if len(topology.Draining) != 0 {
		t.Fatalf("expected no draining versions, got %+v", topology.DrainingVersionNumbers())
	}
}

func seedRedisJobForVersion(ctx context.Context, store *RedisStore, job *Job) error {
	data, err := marshalJob(job)
	if err != nil {
		return err
	}
	pipe := store.client.TxPipeline()
	pipe.HSet(ctx, store.jobKey(job.ID), data)
	pipe.ZAdd(ctx, store.readyKey(job.Queue, job.QueueVersion, job.Partition), redis.Z{
		Score:  score(job.RunAt),
		Member: job.ID,
	})
	_, err = pipe.Exec(ctx)
	return err
}

func startRedis(t *testing.T) (string, func()) {
	t.Helper()
	dir := t.TempDir()
	port := "6389"
	cmd := exec.Command("redis-server", "--save", "", "--appendonly", "no", "--port", port, "--dir", dir)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start redis-server: %v", err)
	}
	addr := "127.0.0.1:" + port

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		client := redis.NewClient(&redis.Options{Addr: addr})
		if err := client.Ping(context.Background()).Err(); err == nil {
			_ = client.Close()
			return addr, func() {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
		}
		_ = client.Close()
		time.Sleep(50 * time.Millisecond)
	}
	_ = cmd.Process.Kill()
	_, _ = cmd.Process.Wait()
	t.Fatalf("redis-server did not become ready on port %s", port)
	return "", func() {}
}
