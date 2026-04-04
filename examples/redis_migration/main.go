package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/yuseferi/scheduler"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "topology":
		runTopology(os.Args[2:])
	case "promote":
		runPromote(os.Args[2:])
	case "complete":
		runComplete(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
}

func runTopology(args []string) {
	fs := flag.NewFlagSet("topology", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:6379", "Redis address")
	prefix := fs.String("prefix", "scheduler", "Scheduler Redis prefix")
	queue := fs.String("queue", "default", "Logical queue name")
	fs.Parse(args)

	store := newStore(*addr, *prefix)
	topology, err := store.QueueTopology(context.Background(), *queue)
	if err != nil {
		log.Fatalf("load topology: %v", err)
	}

	fmt.Printf("queue=%s active=v%d partitions=%d\n", *queue, topology.Active.Version, topology.Active.Partitions)
	if len(topology.Draining) == 0 {
		fmt.Println("draining=none")
		return
	}
	parts := make([]string, 0, len(topology.Draining))
	for _, version := range topology.Draining {
		parts = append(parts, fmt.Sprintf("v%d(partitions=%d)", version.Version, version.Partitions))
	}
	fmt.Printf("draining=%s\n", strings.Join(parts, ", "))
}

func runPromote(args []string) {
	fs := flag.NewFlagSet("promote", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:6379", "Redis address")
	prefix := fs.String("prefix", "scheduler", "Scheduler Redis prefix")
	queue := fs.String("queue", "default", "Logical queue name")
	version := fs.Int("version", 0, "New active queue version")
	partitions := fs.Int("partitions", 0, "Partition count for the new active version")
	fs.Parse(args)

	if *version <= 0 || *partitions <= 0 {
		log.Fatal("both -version and -partitions must be > 0")
	}

	store := newStore(*addr, *prefix)
	topology, err := store.PromoteQueueVersion(context.Background(), *queue, scheduler.QueueVersionConfig{
		Version:    *version,
		Partitions: *partitions,
	})
	if err != nil {
		log.Fatalf("promote queue version: %v", err)
	}

	fmt.Printf("promoted queue=%s active=v%d partitions=%d draining=%v\n",
		*queue,
		topology.Active.Version,
		topology.Active.Partitions,
		topology.DrainingVersionNumbers(),
	)
}

func runComplete(args []string) {
	fs := flag.NewFlagSet("complete", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:6379", "Redis address")
	prefix := fs.String("prefix", "scheduler", "Scheduler Redis prefix")
	queue := fs.String("queue", "default", "Logical queue name")
	version := fs.Int("version", 0, "Draining queue version to remove")
	fs.Parse(args)

	if *version <= 0 {
		log.Fatal("-version must be > 0")
	}

	store := newStore(*addr, *prefix)
	topology, err := store.CompleteDrainingVersion(context.Background(), *queue, *version)
	if err != nil {
		log.Fatalf("complete draining version: %v", err)
	}

	fmt.Printf("completed draining version v%d for queue=%s; active=v%d draining=%v\n",
		*version,
		*queue,
		topology.Active.Version,
		topology.DrainingVersionNumbers(),
	)
}

func newStore(addr, prefix string) *scheduler.RedisStore {
	client := redis.NewClient(&redis.Options{
		Addr:        addr,
		DialTimeout: 5 * time.Second,
		ReadTimeout: 5 * time.Second,
	})
	return scheduler.NewRedisStoreWithConfig(client, scheduler.RedisConfig{
		Prefix:        prefix,
		Partitions:    1,
		ActiveVersion: 1,
	})
}

func usage() {
	fmt.Fprintf(os.Stderr, `redis_migration manages scheduler Redis queue topology.

Usage:
  redis_migration topology -addr 127.0.0.1:6379 -prefix scheduler -queue default
  redis_migration promote -addr 127.0.0.1:6379 -prefix scheduler -queue default -version 2 -partitions 8
  redis_migration complete -addr 127.0.0.1:6379 -prefix scheduler -queue default -version 1
`)
}
