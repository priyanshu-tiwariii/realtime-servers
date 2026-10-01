package broker

import (
	"log"
	"runtime"
	"sync"
	"time"

	"github.com/havren/thaliq-realtime/internal/application/ports"
	"github.com/havren/thaliq-realtime/internal/domain"
	"github.com/havren/thaliq-realtime/pkg/sse"
)

// MemoryBroker implements ports.EventBroker using in-memory concurrent primitives.
type MemoryBroker struct {
	mu        sync.RWMutex
	channels  map[string]map[domain.Client]bool
	clients   map[domain.Client]string
	buffer    ports.EventBuffer
	startTime time.Time
}

var _ ports.EventBroker = (*MemoryBroker)(nil)

// NewMemoryBroker constructs an in-memory event broker with ring buffer history.
func NewMemoryBroker(buffer ports.EventBuffer) *MemoryBroker {
	return &MemoryBroker{
		channels:  make(map[string]map[domain.Client]bool),
		clients:   make(map[domain.Client]string),
		buffer:    buffer,
		startTime: time.Now(),
	}
}

func (b *MemoryBroker) Register(client domain.Client) {
	b.mu.Lock()
	defer b.mu.Unlock()

	channel := client.Channel()
	if _, exists := b.channels[channel]; !exists {
		b.channels[channel] = make(map[domain.Client]bool)
	}

	b.channels[channel][client] = true
	b.clients[client] = channel

	log.Printf("[broker] Client %s subscribed to channel %s (total clients: %d)", client.ID()[:8], channel, len(b.clients))
}

func (b *MemoryBroker) Unregister(client domain.Client) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if channel, ok := b.clients[client]; ok {
		delete(b.clients, client)
		if clients, chOk := b.channels[channel]; chOk {
			delete(clients, client)
			if len(clients) == 0 {
				delete(b.channels, channel)
			}
		}
		client.Close()
		log.Printf("[broker] Client %s unsubscribed from %s (remaining: %d)", client.ID()[:8], channel, len(b.clients))
	}
}

func (b *MemoryBroker) Publish(event *domain.StreamEvent) int {
	if b.buffer != nil {
		b.buffer.Add(event)
	}

	b.mu.RLock()
	defer b.mu.RUnlock()

	clients, exists := b.channels[event.Topic]
	if !exists || len(clients) == 0 {
		return 0
	}

	rawBytes := sse.EncodeEventWithMeta(
		event.Timestamp,
		event.Event,
		string(event.Priority),
		event.Sound,
		event.VibratePattern,
		event.RequireAck,
		event.Payload,
	)
	delivered := 0

	for client := range clients {
		if client.Enqueue(rawBytes) {
			delivered++
		}
	}

	return delivered
}

func (b *MemoryBroker) GetHistory(topic string, sinceTimestamp int64) []*domain.StreamEvent {
	if b.buffer == nil {
		return nil
	}
	return b.buffer.GetSince(topic, sinceTimestamp)
}

func (b *MemoryBroker) Stats() ports.BrokerStats {
	b.mu.RLock()
	defer b.mu.RUnlock()

	breakdown := make(map[string]int)
	for ch, subscribers := range b.channels {
		breakdown[ch] = len(subscribers)
	}

	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	return ports.BrokerStats{
		TotalConnections: len(b.clients),
		ActiveChannels:   len(b.channels),
		ChannelBreakdown: breakdown,
		UptimeSeconds:    int64(time.Since(b.startTime).Seconds()),
		Goroutines:       runtime.NumGoroutine(),
		MemoryAllocMB:    float64(m.Alloc) / 1024 / 1024,
	}
}

func (b *MemoryBroker) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()

	log.Printf("[broker] Closing all %d client connections...", len(b.clients))
	for client := range b.clients {
		client.Close()
	}
	b.channels = make(map[string]map[domain.Client]bool)
	b.clients = make(map[domain.Client]string)
}
