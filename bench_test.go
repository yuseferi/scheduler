package scheduler

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func BenchmarkStoreLifecycle(b *testing.B) {
	b.Run("memory/full-cycle", func(b *testing.B) {
		store := NewMemoryStore()
		benchmarkStoreLifecycle(b, store)
	})

	b.Run("redis/full-cycle/p1", func(b *testing.B) {
		benchmarkRedisLifecycle(b, 1)
	})

	b.Run("redis/full-cycle/p8", func(b *testing.B) {
		benchmarkRedisLifecycle(b, 8)
	})
}

func BenchmarkWorkerThroughput(b *testing.B) {
	b.Run("memory/worker", func(b *testing.B) {
		store := NewMemoryStore()
		benchmarkWorkerThroughput(b, store)
	})

	b.Run("redis/worker/p1", func(b *testing.B) {
		benchmarkRedisWorker(b, 1)
	})

	b.Run("redis/worker/p8", func(b *testing.B) {
		benchmarkRedisWorker(b, 8)
	})
}

func benchmarkRedisLifecycle(b *testing.B, partitions int) {
	addr, cleanup := startRedisForBench(b)
	defer cleanup()

	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	store := NewRedisStoreWithConfig(client, RedisConfig{
		Prefix:     fmt.Sprintf("bench-lifecycle-p%d", partitions),
		Partitions: partitions,
	})
	benchmarkStoreLifecycle(b, store)
}

func benchmarkStoreLifecycle(b *testing.B, store Store) {
	ctx := context.Background()
	now := time.Now().UTC()
	batchSize := 128

	b.ResetTimer()
	for i := 0; i < b.N; i += batchSize {
		count := minInt(batchSize, b.N-i)
		for j := range count {
			jobNow := now.Add(time.Duration(i+j) * time.Nanosecond)
			job := &Job{
				ID:         fmt.Sprintf("job-%d", i+j),
				Queue:      "default",
				Type:       "bench",
				Payload:    []byte(`{}`),
				State:      JobStateScheduled,
				RunAt:      jobNow,
				CreatedAt:  jobNow,
				UpdatedAt:  jobNow,
				Timeout:    time.Second,
				MaxRetries: 3,
			}
			if err := store.Enqueue(ctx, job); err != nil {
				b.Fatal(err)
			}
		}

		promoteNow := now.Add(time.Duration(i+count) * time.Nanosecond)
		moved, err := store.PromoteDueJobs(ctx, []string{"default"}, promoteNow, count)
		if err != nil {
			b.Fatal(err)
		}
		if moved != count {
			b.Fatalf("expected to promote %d jobs, got %d", count, moved)
		}

		leases, err := store.LeaseJobs(ctx, []string{"default"}, "bench-worker", promoteNow, count, 2*time.Second)
		if err != nil {
			b.Fatal(err)
		}
		if len(leases) != count {
			b.Fatalf("expected to lease %d jobs, got %d", count, len(leases))
		}

		renewals := make([]LeaseRenewal, 0, len(leases))
		completions := make([]LeaseCompletion, 0, len(leases))
		for _, lease := range leases {
			renewals = append(renewals, LeaseRenewal{
				JobID:   lease.Job.ID,
				LeaseID: lease.LeaseID,
			})
			completions = append(completions, LeaseCompletion{
				JobID:      lease.Job.ID,
				LeaseID:    lease.LeaseID,
				FinishedAt: promoteNow.Add(10 * time.Millisecond),
			})
		}

		if err := store.RenewLeases(ctx, renewals, promoteNow.Add(5*time.Millisecond), 2*time.Second); err != nil {
			b.Fatal(err)
		}
		if err := store.CompleteLeases(ctx, completions); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkRedisWorker(b *testing.B, partitions int) {
	addr, cleanup := startRedisForBench(b)
	defer cleanup()

	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	store := NewRedisStoreWithConfig(client, RedisConfig{
		Prefix:     fmt.Sprintf("bench-worker-p%d", partitions),
		Partitions: partitions,
	})
	benchmarkWorkerThroughput(b, store)
}

func benchmarkWorkerThroughput(b *testing.B, store Store) {
	ctx := context.Background()
	producer, err := NewProducer(store, DefaultProducerConfig())
	if err != nil {
		b.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	config := DefaultWorkerConfig("bench-worker")
	config.Concurrency = 32
	config.BatchSize = 64
	config.QueueBuffer = 2
	config.MaxInFlight = 128
	config.PollInterval = 2 * time.Millisecond
	config.HeartbeatInterval = 20 * time.Millisecond
	config.LeaseDuration = 250 * time.Millisecond

	worker, err := NewWorker(store, config, logger, NopMetrics{})
	if err != nil {
		b.Fatal(err)
	}

	var processed atomic.Int64
	target := int64(b.N)
	done := make(chan struct{})

	worker.Handle("bench", func(ctx context.Context, job *Job) error {
		if processed.Add(1) == target {
			select {
			case <-done:
			default:
				close(done)
			}
		}
		return nil
	})

	now := time.Now().UTC()
	for i := 0; i < b.N; i++ {
		_, err := producer.Enqueue(ctx, EnqueueOptions{
			ID:         fmt.Sprintf("job-%d", i),
			Queue:      "default",
			Type:       "bench",
			Payload:    []byte(`{}`),
			RunAt:      now,
			MaxRetries: 3,
			Timeout:    time.Second,
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = worker.Start(runCtx)
	}()

	b.ResetTimer()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		b.Fatalf("timed out waiting for %d jobs, processed %d", b.N, processed.Load())
	}
	b.StopTimer()
	cancel()
}

func startRedisForBench(b *testing.B) (string, func()) {
	b.Helper()
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		client := redis.NewClient(&redis.Options{Addr: addr})
		defer client.Close()
		if err := client.Ping(context.Background()).Err(); err != nil {
			b.Fatalf("ping redis at REDIS_ADDR=%s: %v", addr, err)
		}
		return addr, func() {}
	}

	if _, err := exec.LookPath("redis-server"); err != nil {
		b.Skip("redis-server not found in PATH and REDIS_ADDR is not set")
	}

	dir := b.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("reserve redis port: %v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	cmd := exec.Command("redis-server", "--save", "", "--appendonly", "no", "--port", fmt.Sprint(port), "--dir", dir)
	if err := cmd.Start(); err != nil {
		b.Fatalf("start redis-server: %v", err)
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
	b.Fatalf("redis-server did not become ready on port %d", port)
	return "", func() {}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
