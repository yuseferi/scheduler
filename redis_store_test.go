package scheduler

import (
	"context"
	"errors"
	"fmt"
	"net"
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

func TestRedisStoreRenewsAndCompletesBatchLeases(t *testing.T) {
	addr, cleanup := startRedis(t)
	defer cleanup()

	client := redis.NewClient(&redis.Options{Addr: addr})
	store := NewRedisStore(client, "test-scheduler-renew-complete")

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
	if len(leases) != 3 {
		t.Fatalf("expected 3 leases, got %d", len(leases))
	}
	leaseByJobID := make(map[string]*Lease, len(leases))
	for _, lease := range leases {
		leaseByJobID[lease.Job.ID] = lease
	}

	if err := store.RenewLeases(context.Background(), []LeaseRenewal{
		{JobID: leaseByJobID["job-success"].Job.ID, LeaseID: leaseByJobID["job-success"].LeaseID},
		{JobID: leaseByJobID["job-retry"].Job.ID, LeaseID: leaseByJobID["job-retry"].LeaseID},
	}, now.Add(time.Second), 2*time.Second); err != nil {
		t.Fatalf("renew leases: %v", err)
	}
	if err := store.RenewLease(context.Background(), leaseByJobID["job-success"].Job.ID, "wrong-lease", now, time.Second); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("expected lease conflict, got %v", err)
	}
	if err := store.RenewLeases(context.Background(), []LeaseRenewal{{JobID: "missing", LeaseID: "lease"}}, now, time.Second); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected job not found, got %v", err)
	}

	err = store.CompleteLeases(context.Background(), []LeaseCompletion{
		{
			JobID:      leaseByJobID["job-success"].Job.ID,
			LeaseID:    leaseByJobID["job-success"].LeaseID,
			FinishedAt: now.Add(2 * time.Second),
		},
		{
			JobID:      leaseByJobID["job-retry"].Job.ID,
			LeaseID:    leaseByJobID["job-retry"].LeaseID,
			FinishedAt: now.Add(2 * time.Second),
			RetryAt:    now.Add(3 * time.Second),
			Failure:    "temporary failure",
		},
		{
			JobID:      leaseByJobID["job-dead"].Job.ID,
			LeaseID:    leaseByJobID["job-dead"].LeaseID,
			FinishedAt: now.Add(2 * time.Second),
			Failure:    "permanent failure",
			Dead:       true,
		},
	})
	if err != nil {
		t.Fatalf("complete leases: %v", err)
	}

	stats, err := store.Stats(context.Background(), []string{"default"})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats[0].Ready != 0 || stats[0].Leased != 0 || stats[0].RetryWait != 1 {
		t.Fatalf("unexpected active stats: %+v", stats[0])
	}

	retryJob, err := store.loadJob(context.Background(), "job-retry")
	if err != nil {
		t.Fatalf("load retry job: %v", err)
	}
	if retryJob.State != JobStateRetryWait || retryJob.LastError != "temporary failure" {
		t.Fatalf("expected retry job to be in retry_wait, got %+v", retryJob)
	}
	deadJob, err := store.loadJob(context.Background(), "job-dead")
	if err != nil {
		t.Fatalf("load dead job: %v", err)
	}
	if deadJob.State != JobStateDead {
		t.Fatalf("expected dead job state, got %s", deadJob.State)
	}
}

func TestRedisStoreTopologyValidationAndHelpers(t *testing.T) {
	addr, cleanup := startRedis(t)
	defer cleanup()

	client := redis.NewClient(&redis.Options{Addr: addr})
	store := NewRedisStoreWithConfig(client, RedisConfig{
		Prefix:        "test-scheduler-helpers",
		Partitions:    4,
		ActiveVersion: 2,
	})

	topology, err := store.QueueTopology(context.Background(), "default")
	if err != nil {
		t.Fatalf("queue topology: %v", err)
	}
	if topology.Active.Version != 2 || topology.Active.Partitions != 4 {
		t.Fatalf("unexpected default topology: %+v", topology.Active)
	}

	if _, err := store.PromoteQueueVersion(context.Background(), "default", QueueVersionConfig{Version: 2, Partitions: 8}); err == nil {
		t.Fatal("expected promotion to reject non-incrementing version")
	}
	if _, err := store.CompleteDrainingVersion(context.Background(), "default", 99); err == nil {
		t.Fatal("expected missing draining version error")
	}
	if err := store.ConfigureQueue(context.Background(), "broken", QueueVersionConfig{}, nil); err == nil {
		t.Fatal("expected invalid active version error")
	}
	if err := store.ConfigureQueue(context.Background(), "broken", QueueVersionConfig{Version: 1}, nil); err == nil {
		t.Fatal("expected invalid partition error")
	}

	if store.partitionFor("job-1", 1) != 0 {
		t.Fatal("single partition should always map to zero")
	}
	if store.partitionFor("job-1", 4) < 0 || store.partitionFor("job-1", 4) >= 4 {
		t.Fatal("partition should be within range")
	}

	rawJob, err := marshalJob(&Job{
		ID:           "job-marshal",
		Queue:        "default",
		QueueVersion: 2,
		Partition:    3,
		Type:         "demo",
		Payload:      []byte(`{"ok":true}`),
		Metadata:     map[string]string{"env": "test"},
		State:        JobStateReady,
		RunAt:        nowish(),
		CreatedAt:    nowish(),
		UpdatedAt:    nowish(),
		Timeout:      time.Second,
		MaxRetries:   3,
	})
	if err != nil {
		t.Fatalf("marshal job: %v", err)
	}
	job, err := unmarshalJob(mapStringAnyToString(rawJob))
	if err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if job.QueueVersion != 2 || job.Partition != 3 || string(job.Payload) != `{"ok":true}` {
		t.Fatalf("unexpected unmarshaled job: %+v", job)
	}
	if _, err := unmarshalJob(map[string]string{"metadata": "{bad"}); err == nil {
		t.Fatal("expected invalid metadata error")
	}
	if parseTime("") != (time.Time{}) {
		t.Fatal("expected empty parse time to return zero time")
	}
	if formatTime(time.Time{}) != "" {
		t.Fatal("expected zero time to format as empty string")
	}
	if score(time.Unix(2, 0).UTC()) != 2 {
		t.Fatalf("expected second-based score, got %v", score(time.Unix(2, 0).UTC()))
	}
	if makeLeasePrefix("worker-1", time.Unix(2, 5).UTC()) == "" || jobLeaseID("worker-1", "job-1", time.Unix(2, 5).UTC()) == "" {
		t.Fatal("expected lease helpers to return non-empty values")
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

func mapStringAnyToString(values map[string]any) map[string]string {
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = fmt.Sprint(value)
	}
	return out
}

func nowish() time.Time {
	return time.Unix(1700000000, 0).UTC()
}

func startRedis(t *testing.T) (string, func()) {
	t.Helper()
	dir := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve redis port: %v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	cmd := exec.Command("redis-server", "--save", "", "--appendonly", "no", "--port", fmt.Sprint(port), "--dir", dir)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start redis-server: %v", err)
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)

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
	t.Fatalf("redis-server did not become ready on port %d", port)
	return "", func() {}
}
