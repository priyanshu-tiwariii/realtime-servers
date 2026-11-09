package broker

import (
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/internal/infrastructure/buffer"
	"sync"
	"testing"
)

func TestConcurrentEventIDsAndReplay(t *testing.T) {
	b := NewMemoryBroker(buffer.NewRingBuffer(1000))
	var wg sync.WaitGroup
	for i := 0; i < 500; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.Publish(domain.NewStreamEvent("session:test", "order.updated", map[string]any{}))
		}()
	}
	wg.Wait()
	events := b.GetHistory("session:test", 1)
	if len(events) != 500 {
		t.Fatalf("lost events: %d", len(events))
	}
	seen := map[int64]bool{}
	var previous int64
	for _, ev := range events {
		if seen[ev.Timestamp] || ev.Timestamp <= previous {
			t.Fatal("duplicate or out-of-order resume cursor")
		}
		seen[ev.Timestamp] = true
		previous = ev.Timestamp
	}
}

func TestSlowConsumerReconnectsInsteadOfDroppingUpdates(t *testing.T) {
	c := NewSSEClient("session:test", "test")
	for i := 0; i < defaultClientBufferSize; i++ {
		if !c.Enqueue([]byte("event")) {
			t.Fatal("buffer filled early")
		}
	}
	if c.Enqueue([]byte("overflow")) {
		t.Fatal("expected backpressure")
	}
	select {
	case <-c.DoneChannel():
	default:
		t.Fatal("slow consumer should reconnect and resync")
	}
}
