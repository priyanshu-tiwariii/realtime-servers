package broker

import (
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/internal/infrastructure/buffer"
	"testing"
	"time"
)

type blockingClient struct {
	entered chan struct{}
	release chan struct{}
}

func (c *blockingClient) DoneChannel() <-chan struct{} { return nil }
func (c *blockingClient) SendChannel() <-chan []byte   { return nil }

func (c *blockingClient) ID() string          { return "blocking-client" }
func (c *blockingClient) Channel() string     { return "session:blocked" }
func (c *blockingClient) Enqueue([]byte) bool { close(c.entered); <-c.release; return true }
func (c *blockingClient) Close()              {}

func TestUnrelatedChannelDoesNotWaitForFanout(t *testing.T) {
	b := NewMemoryBroker(buffer.NewRingBuffer(50))
	c := &blockingClient{make(chan struct{}), make(chan struct{})}
	b.Register(c)
	defer b.Close()
	defer close(c.release)
	go b.Publish(domain.NewStreamEvent(c.Channel(), "update", nil))
	<-c.entered
	done := make(chan struct{})
	go func() { b.Publish(domain.NewStreamEvent("session:other", "update", nil)); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("unrelated channel blocked behind fanout")
	}
}

func BenchmarkPublish(b *testing.B) {
	broker := NewMemoryBroker(buffer.NewRingBuffer(50))
	defer broker.Close()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			broker.Publish(domain.NewStreamEvent("session:benchmark", "update", map[string]any{"id": "order"}))
		}
	})
}
