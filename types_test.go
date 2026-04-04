package scheduler

import (
	"encoding/hex"
	"testing"
	"time"
)

func TestRetryPolicyValidateRejectsBadValues(t *testing.T) {
	tests := []struct {
		name   string
		policy RetryPolicy
	}{
		{
			name: "negative max retries",
			policy: RetryPolicy{
				MaxRetries:     -1,
				InitialBackoff: time.Second,
				MaxBackoff:     time.Second,
				Multiplier:     1,
			},
		},
		{
			name: "non-positive initial backoff",
			policy: RetryPolicy{
				MaxRetries:     1,
				InitialBackoff: 0,
				MaxBackoff:     time.Second,
				Multiplier:     1,
			},
		},
		{
			name: "max backoff below initial",
			policy: RetryPolicy{
				MaxRetries:     1,
				InitialBackoff: 2 * time.Second,
				MaxBackoff:     time.Second,
				Multiplier:     1,
			},
		},
		{
			name: "multiplier below one",
			policy: RetryPolicy{
				MaxRetries:     1,
				InitialBackoff: time.Second,
				MaxBackoff:     time.Second,
				Multiplier:     0.5,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.policy.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestEnqueueOptionsValidateRejectsBadValues(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name string
		opts EnqueueOptions
	}{
		{
			name: "missing type",
			opts: EnqueueOptions{
				Queue:      "default",
				RunAt:      now.Add(time.Second),
				MaxRetries: 1,
				Timeout:    time.Second,
			},
		},
		{
			name: "missing queue",
			opts: EnqueueOptions{
				Type:       "email.send",
				RunAt:      now.Add(time.Second),
				MaxRetries: 1,
				Timeout:    time.Second,
			},
		},
		{
			name: "missing run_at",
			opts: EnqueueOptions{
				Queue:      "default",
				Type:       "email.send",
				MaxRetries: 1,
				Timeout:    time.Second,
			},
		},
		{
			name: "negative retries",
			opts: EnqueueOptions{
				Queue:      "default",
				Type:       "email.send",
				RunAt:      now.Add(time.Second),
				MaxRetries: -1,
				Timeout:    time.Second,
			},
		},
		{
			name: "negative timeout",
			opts: EnqueueOptions{
				Queue:      "default",
				Type:       "email.send",
				RunAt:      now.Add(time.Second),
				MaxRetries: 1,
				Timeout:    -1 * time.Second,
			},
		},
		{
			name: "too far in past",
			opts: EnqueueOptions{
				Queue:      "default",
				Type:       "email.send",
				RunAt:      now.Add(-2 * time.Minute),
				MaxRetries: 1,
				Timeout:    time.Second,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.opts.Validate(now); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestCloneJobDeepCopiesPayloadAndMetadata(t *testing.T) {
	original := &Job{
		ID:       "job-1",
		Payload:  []byte(`{"hello":"world"}`),
		Metadata: map[string]string{"env": "test"},
	}

	cloned := cloneJob(original)
	if cloned == original {
		t.Fatal("expected clone to allocate a new job")
	}

	cloned.Payload[2] = 'X'
	cloned.Metadata["env"] = "prod"

	if string(original.Payload) != `{"hello":"world"}` {
		t.Fatalf("expected original payload to remain unchanged, got %s", original.Payload)
	}
	if original.Metadata["env"] != "test" {
		t.Fatalf("expected original metadata to remain unchanged, got %q", original.Metadata["env"])
	}
	if cloneJob(nil) != nil {
		t.Fatal("expected nil input to return nil")
	}
}

func TestHelpersProduceStableFormats(t *testing.T) {
	now := time.Unix(1, 23).UTC()
	leaseID := makeLeaseID("worker-1", "job-1", now)
	if leaseID == "" {
		t.Fatal("expected non-empty lease id")
	}

	firstHash := hashString("job-1")
	if firstHash == 0 {
		t.Fatal("expected non-zero hash for non-empty string")
	}
	if hashString("job-1") != firstHash {
		t.Fatal("expected deterministic hash")
	}

	id := defaultID()
	if len(id) != 32 {
		t.Fatalf("expected 32-char hex id, got %q", id)
	}
	if _, err := hex.DecodeString(id); err != nil {
		t.Fatalf("expected hex id, got %v", err)
	}
}
