package scheduler

import (
	"fmt"
	"testing"
	"time"
)

func TestQueueTopologyAllVersionsOrdersActiveFirst(t *testing.T) {
	topology := QueueTopology{
		Active: QueueVersionConfig{Version: 3, Partitions: 8, Status: "active"},
		Draining: []QueueVersionConfig{
			{Version: 2, Partitions: 4, Status: "draining"},
			{Version: 1, Partitions: 2, Status: "draining"},
		},
	}

	versions := topology.allVersions()
	if len(versions) != 3 {
		t.Fatalf("expected 3 versions, got %d", len(versions))
	}
	if versions[0].Status != "active" || versions[0].Version != 3 {
		t.Fatalf("expected active version first, got %+v", versions[0])
	}
	if versions[1].Version != 1 || versions[2].Version != 2 {
		t.Fatalf("expected draining versions sorted ascending, got %+v", versions)
	}
}

func TestNewRedisStoreDefaults(t *testing.T) {
	store := NewRedisStore(nil, "")
	if store.prefix != "scheduler" {
		t.Fatalf("expected default prefix scheduler, got %q", store.prefix)
	}
	if store.partitions != 1 {
		t.Fatalf("expected default partitions 1, got %d", store.partitions)
	}
	if store.defaultVersion != 1 {
		t.Fatalf("expected default version 1, got %d", store.defaultVersion)
	}
}

func TestNewRedisStoreWithConfigAppliesFallbacks(t *testing.T) {
	store := NewRedisStoreWithConfig(nil, RedisConfig{})
	if store.prefix != "scheduler" {
		t.Fatalf("expected default prefix scheduler, got %q", store.prefix)
	}
	if store.partitions != 1 {
		t.Fatalf("expected fallback partitions 1, got %d", store.partitions)
	}
	if store.defaultVersion != 1 {
		t.Fatalf("expected fallback version 1, got %d", store.defaultVersion)
	}

	custom := NewRedisStoreWithConfig(nil, RedisConfig{
		Prefix:        "custom",
		Partitions:    8,
		ActiveVersion: 3,
	})
	if custom.prefix != "custom" || custom.partitions != 8 || custom.defaultVersion != 3 {
		t.Fatalf("unexpected custom redis store config: %+v", custom)
	}
}

func TestRedisStoreKeyAndPartitionHelpers(t *testing.T) {
	store := NewRedisStoreWithConfig(nil, RedisConfig{
		Prefix:        "scheduler",
		Partitions:    4,
		ActiveVersion: 2,
	})

	if got := store.jobKey("job-1"); got != "scheduler:job:job-1" {
		t.Fatalf("unexpected job key: %s", got)
	}
	if got := store.jobPrefix(); got != "scheduler:job:" {
		t.Fatalf("unexpected job prefix: %s", got)
	}
	if got := store.scheduledKey("default", 2, 1); got != "scheduler:queue:default:v2:p1:scheduled" {
		t.Fatalf("unexpected scheduled key: %s", got)
	}
	if got := store.readyKey("default", 2, 1); got != "scheduler:queue:default:v2:p1:ready" {
		t.Fatalf("unexpected ready key: %s", got)
	}
	if got := store.leasedKey("default", 2, 1); got != "scheduler:queue:default:v2:p1:leased" {
		t.Fatalf("unexpected leased key: %s", got)
	}
	if got := store.retryKey("default", 2, 1); got != "scheduler:queue:default:v2:p1:retry" {
		t.Fatalf("unexpected retry key: %s", got)
	}
	if got := store.idempotencyKey("idem-1"); got != "scheduler:idem:idem-1" {
		t.Fatalf("unexpected idempotency key: %s", got)
	}
	if got := store.queueMetaKey("default"); got != "scheduler:meta:queue:default" {
		t.Fatalf("unexpected queue meta key: %s", got)
	}
	if got := store.queueVersionKey("default", 2); got != "scheduler:meta:queue:default:v2" {
		t.Fatalf("unexpected queue version key: %s", got)
	}
	if got := store.queueDrainingKey("default"); got != "scheduler:meta:queue:default:draining" {
		t.Fatalf("unexpected queue draining key: %s", got)
	}
	if got := store.partitionFor("job-1", 1); got != 0 {
		t.Fatalf("single partition should map to zero, got %d", got)
	}
	if got := store.partitionFor("job-1", 4); got < 0 || got >= 4 {
		t.Fatalf("partition should be within range, got %d", got)
	}
}

func TestRedisMarshalAndUnmarshalJobRoundTrip(t *testing.T) {
	now := time.Unix(1700000000, 123).UTC()
	raw, err := marshalJob(&Job{
		ID:             "job-1",
		Queue:          "default",
		QueueVersion:   2,
		Partition:      3,
		Type:           "demo",
		Payload:        []byte(`{"ok":true}`),
		Metadata:       map[string]string{"env": "test"},
		IdempotencyKey: "idem-1",
		State:          JobStateReady,
		RunAt:          now,
		CreatedAt:      now,
		UpdatedAt:      now,
		Timeout:        5 * time.Second,
		Attempts:       2,
		MaxRetries:     3,
		LastError:      "boom",
		LeaseOwner:     "worker-1",
		LeaseExpiresAt: now.Add(time.Second),
		LastFinishedAt: now.Add(2 * time.Second),
	})
	if err != nil {
		t.Fatalf("marshal job: %v", err)
	}

	job, err := unmarshalJob(mapStringAnyToString(raw))
	if err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if job.ID != "job-1" || job.QueueVersion != 2 || job.Partition != 3 {
		t.Fatalf("unexpected roundtrip job identity: %+v", job)
	}
	if string(job.Payload) != `{"ok":true}` || job.Metadata["env"] != "test" {
		t.Fatalf("unexpected roundtrip payload/metadata: %+v", job)
	}
	if job.Timeout != 5*time.Second || job.Attempts != 2 || job.MaxRetries != 3 {
		t.Fatalf("unexpected roundtrip timing/retry fields: %+v", job)
	}
	if job.LeaseOwner != "worker-1" || job.LastError != "boom" {
		t.Fatalf("unexpected roundtrip lease/error fields: %+v", job)
	}
}

func TestRedisHelperFormattingFunctions(t *testing.T) {
	if parseTime("") != (time.Time{}) {
		t.Fatal("expected empty parse time to return zero time")
	}
	if formatTime(time.Time{}) != "" {
		t.Fatal("expected zero time to format as empty string")
	}
	if score(time.Unix(2, 0).UTC()) != 2 {
		t.Fatalf("expected second-based score, got %v", score(time.Unix(2, 0).UTC()))
	}

	now := time.Unix(2, 5).UTC()
	prefix := makeLeasePrefix("worker-1", now)
	if prefix == "" {
		t.Fatal("expected non-empty lease prefix")
	}
	if got := jobLeaseID("worker-1", "job-1", now); got != prefix+"job-1" {
		t.Fatalf("unexpected job lease id: %s", got)
	}
}

func TestUnmarshalJobRejectsInvalidMetadata(t *testing.T) {
	if _, err := unmarshalJob(map[string]string{"metadata": "{bad"}); err == nil {
		t.Fatal("expected metadata unmarshal error")
	}
}

func mapStringAnyToString(values map[string]any) map[string]string {
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = fmt.Sprint(value)
	}
	return out
}
