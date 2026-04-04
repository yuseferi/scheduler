package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/yuseferi/scheduler"
)

type emailPayload struct {
	To       string `json:"to"`
	Template string `json:"template"`
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	client := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:6379",
	})
	defer client.Close()

	store := scheduler.NewRedisStoreWithConfig(client, scheduler.RedisConfig{
		Prefix:        "scheduler-demo",
		Partitions:    4,
		ActiveVersion: 1,
	})

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	workerCfg := scheduler.DefaultWorkerConfig("demo-worker-1")
	workerCfg.Concurrency = 8
	workerCfg.BatchSize = 32
	workerCfg.QueueBuffer = 2
	workerCfg.MaxInFlight = 64
	workerCfg.PollInterval = 200 * time.Millisecond
	workerCfg.HeartbeatInterval = 2 * time.Second
	workerCfg.LeaseDuration = 10 * time.Second

	worker, err := scheduler.NewWorker(store, workerCfg, logger, scheduler.NopMetrics{})
	if err != nil {
		logger.Error("create worker", "error", err)
		os.Exit(1)
	}

	worker.Handle("email.send", func(ctx context.Context, job *scheduler.Job) error {
		var payload emailPayload
		if err := json.Unmarshal(job.Payload, &payload); err != nil {
			return err
		}
		logger.Info("sending email",
			"job_id", job.ID,
			"queue", job.Queue,
			"queue_version", job.QueueVersion,
			"partition", job.Partition,
			"to", payload.To,
			"template", payload.Template,
		)
		time.Sleep(300 * time.Millisecond)
		return nil
	})

	producer, err := scheduler.NewProducer(store, scheduler.DefaultProducerConfig())
	if err != nil {
		logger.Error("create producer", "error", err)
		os.Exit(1)
	}

	for i := 0; i < 5; i++ {
		payload, _ := json.Marshal(emailPayload{
			To:       "team@example.com",
			Template: "welcome",
		})
		_, err := producer.Enqueue(ctx, scheduler.EnqueueOptions{
			Queue:      "default",
			Type:       "email.send",
			Payload:    payload,
			RunAt:      time.Now().Add(time.Duration(i) * time.Second),
			MaxRetries: 3,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			logger.Error("enqueue job", "error", err)
			os.Exit(1)
		}
	}

	logger.Info("demo worker started", "redis", "127.0.0.1:6379", "prefix", "scheduler-demo")
	if err := worker.Start(ctx); err != nil {
		logger.Error("worker stopped with error", "error", err)
		os.Exit(1)
	}
	logger.Info("demo worker stopped")
}
