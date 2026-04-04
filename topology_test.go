package scheduler

import "testing"

func TestDrainingVersionNumbersAreSorted(t *testing.T) {
	topology := QueueTopology{
		Active: QueueVersionConfig{Version: 3, Partitions: 8},
		Draining: []QueueVersionConfig{
			{Version: 2, Partitions: 4},
			{Version: 1, Partitions: 2},
		},
	}

	got := topology.DrainingVersionNumbers()
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("expected [1 2], got %v", got)
	}
}
