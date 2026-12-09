package handlers

import (
	"bufio"
	"context"
	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/havren/serva-realtime/internal/infrastructure/buffer"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type replayBroker struct{ *broker.MemoryBroker }

func (b replayBroker) Register(c domain.Client) {
	b.MemoryBroker.Register(c)
	for _, id := range []int64{100, 200} {
		b.PublishAssigned(&domain.StreamEvent{Topic: c.Channel(), Event: "update", Timestamp: id, Payload: map[string]any{}})
	}
}
func (b replayBroker) GetHistory(topic string, since int64) []*domain.StreamEvent {
	return []*domain.StreamEvent{{Topic: topic, Event: "update", Timestamp: 100, Payload: map[string]any{}}}
}

type streamListener struct{}

func (streamListener) Start()               {}
func (streamListener) Stop()                {}
func (streamListener) EnsureChannel(string) {}
func (streamListener) IsConnected() bool    { return true }
func (streamListener) LastError() string    { return "" }
func TestReplayDoesNotDuplicateQueuedLiveEvent(t *testing.T) {
	b := replayBroker{broker.NewMemoryBroker(buffer.NewRingBuffer(50))}
	defer b.Close()
	h := NewStreamHandler(usecase.NewStreamUseCase(b, streamListener{}), 15)
	server := httptest.NewServer(h)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"?channel=session:test-token-long&last_event_id=1", nil)
	result, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	if result.StatusCode != http.StatusOK {
		t.Fatalf("stream rejected: %d", result.StatusCode)
	}
	scanner := bufio.NewScanner(result.Body)
	count := 0
	resync := false
	for scanner.Scan() {
		if scanner.Text() == "id: 100" {
			count++
		}
		if scanner.Text() == "event: resync" {
			resync = true
		}
		if scanner.Text() == "id: 200" {
			if count != 1 || !resync {
				t.Fatalf("replay count=%d resync=%v", count, resync)
			}
			return
		}
	}
	t.Fatalf("live event missing: %v", scanner.Err())
}
