package scheduler

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	testcontainers "github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

func startRedisContainer(tb testing.TB) (addr string, cleanup func()) {
	tb.Helper()
	cleanup = func() {}

	defer func() {
		if recovered := recover(); recovered != nil {
			tb.Skipf("redis integration requires a Docker-compatible runtime for testcontainers-go: %v", recovered)
		}
	}()

	ctx := context.Background()
	container, err := tcredis.Run(ctx, "redis:7-alpine")
	if err != nil {
		tb.Skipf("redis integration requires a Docker-compatible runtime for testcontainers-go: %v", err)
		return "", cleanup
	}

	connStr, err := container.ConnectionString(ctx)
	if err != nil {
		_ = testcontainers.TerminateContainer(container)
		tb.Fatalf("get redis connection string: %v", err)
	}

	options, err := redis.ParseURL(connStr)
	if err != nil {
		_ = testcontainers.TerminateContainer(container)
		tb.Fatalf("parse redis connection string: %v", err)
	}

	client := redis.NewClient(options)
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		_ = testcontainers.TerminateContainer(container)
		tb.Fatalf("ping redis testcontainer: %v", err)
	}
	_ = client.Close()

	return options.Addr, func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			tb.Fatalf("terminate redis testcontainer: %v", err)
		}
	}
}
