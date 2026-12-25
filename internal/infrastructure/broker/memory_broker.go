package broker

import (
	"hash/fnv"
	"log"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/pkg/sse"
)

// MemoryBroker implements ports.EventBroker using in-memory concurrent primitives.
type MemoryBroker struct {
	mu               sync.RWMutex
	channels         map[string]map[domain.Client]bool
	clients          map[domain.Client]string
	startTime        time.Time
	shards           []*MemoryBroker
	suppressPresence bool
	closed           bool
	published        atomic.Uint64
	failedEnqueues   atomic.Uint64
}

var _ ports.EventBroker = (*MemoryBroker)(nil)

// NewMemoryBroker constructs a sharded in-memory fan-out broker. Replay
// history lives in PostgreSQL, so the broker keeps no event buffer.
func NewMemoryBroker() *MemoryBroker {
	b := &MemoryBroker{startTime: time.Now()}
	for i := 0; i < 64; i++ {
		b.shards = append(b.shards, newShard())
	}
	return b
}

func newShard() *MemoryBroker {
	return &MemoryBroker{
		channels:         make(map[string]map[domain.Client]bool),
		clients:          make(map[domain.Client]string),
		startTime:        time.Now(),
		suppressPresence: true,
	}
}

func (b *MemoryBroker) shard(topic string) *MemoryBroker {
	h := fnv.New32a()
	_, _ = h.Write([]byte(topic))
	return b.shards[h.Sum32()%uint32(len(b.shards))]
}
func (b *MemoryBroker) DisableLocalPresence() { b.suppressPresence = true }

func (b *MemoryBroker) Register(client domain.Client) {
	if len(b.shards) > 0 {
		b.shard(client.Channel()).Register(client)
		if !b.suppressPresence {
			b.publishPresence(client.Channel())
		}
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		client.Close()
		return
	}

	channel := client.Channel()
	if _, exists := b.channels[channel]; !exists {
		b.channels[channel] = make(map[domain.Client]bool)
	}

	b.channels[channel][client] = true
	b.clients[client] = channel

}

func (b *MemoryBroker) Unregister(client domain.Client) {
	if len(b.shards) > 0 {
		b.shard(client.Channel()).Unregister(client)
		if !b.suppressPresence {
			b.publishPresence(client.Channel())
		}
		return
	}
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
	}
}

func (b *MemoryBroker) publishPresence(channel string) {
	parts := strings.Split(channel, ":")
	if len(parts) != 3 || parts[0] != "branch" {
		return
	}
	prefix := "branch:" + parts[1] + ":"
	roles := []string{}
	payload := map[string]any{"branchId": parts[1]}
	for _, role := range []string{"kitchen", "waiter", "cashier"} {
		online := b.channelCount(prefix+role) > 0
		payload[role+"Online"] = online
		if online {
			roles = append(roles, role)
		}
	}
	payload["activeRoles"] = roles
	for _, role := range []string{"kitchen", "waiter", "cashier"} {
		b.Publish(domain.NewStreamEvent(prefix+role, "presence.update", payload))
	}
}

func (b *MemoryBroker) channelCount(topic string) int {
	if len(b.shards) > 0 {
		return b.shard(topic).channelCount(topic)
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.channels[topic])
}

func (b *MemoryBroker) Publish(event *domain.StreamEvent) int {
	return b.publish(event, false)
}

// PublishAssigned preserves the cursor assigned by the shared stream.
func (b *MemoryBroker) PublishAssigned(event *domain.StreamEvent) int {
	return b.publish(event, true)
}

func (b *MemoryBroker) publish(event *domain.StreamEvent, assigned bool) int {
	if event == nil {
		return 0
	}
	if event.Topic == domain.RevocationTopic {
		return b.revoke(event)
	}
	if len(b.shards) > 0 {
		return b.shard(event.Topic).publish(event, assigned)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0
	}
	b.published.Add(1)
	// Assign the cursor at publication so concurrent producers cannot replay out of order.
	if !assigned {
		event.Timestamp = domain.NextEventID()
	}
	clients, exists := b.channels[event.Topic]
	if !exists || len(clients) == 0 {
		return 0
	}

	rawBytes := sse.Encode(event)
	delivered := 0

	for client := range clients {
		if client.Enqueue(rawBytes) {
			delivered++
		} else {
			b.failedEnqueues.Add(1)
		}
	}

	return delivered
}

// revoke ends every local stream the access change applies to. Clients
// reconnect and the ticket issuer re-checks their current access.
func (b *MemoryBroker) revoke(event *domain.StreamEvent) int {
	revocation, ok := domain.RevocationFromPayload(event.Payload)
	if !ok {
		return 0
	}
	shards := b.shards
	if len(shards) == 0 {
		shards = []*MemoryBroker{b}
	}
	closed := 0
	for _, shard := range shards {
		shard.mu.RLock()
		for client, channel := range shard.clients {
			claimed, ok := client.(domain.ClaimedClient)
			var claims domain.StreamClaims
			if ok {
				claims = claimed.Claims()
			}
			if revocation.Matches(channel, claims) {
				client.Close()
				closed++
			}
		}
		shard.mu.RUnlock()
	}
	if closed > 0 {
		log.Printf("[broker] access revoked (%s): closed %d streams", revocation.Scope, closed)
	}
	return closed
}

func (b *MemoryBroker) Stats() ports.BrokerStats {
	if len(b.shards) > 0 {
		stats := ports.BrokerStats{ChannelBreakdown: map[string]int{}, UptimeSeconds: int64(time.Since(b.startTime).Seconds()), Goroutines: runtime.NumGoroutine()}
		for _, shard := range b.shards {
			stats.PublishedEvents += shard.published.Load()
			stats.FailedEnqueues += shard.failedEnqueues.Load()
			shard.mu.RLock()
			for topic, clients := range shard.channels {
				stats.ChannelBreakdown[topic] = len(clients)
				stats.TotalConnections += len(clients)
			}
			shard.mu.RUnlock()
		}
		stats.ActiveChannels = len(stats.ChannelBreakdown)
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		stats.MemoryAllocMB = float64(m.Alloc) / 1024 / 1024
		return stats
	}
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
	if len(b.shards) > 0 {
		for _, shard := range b.shards {
			shard.Close()
		}
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true

	if len(b.clients) > 0 {
		log.Printf("[broker] Closing %d client connections...", len(b.clients))
	}
	for client := range b.clients {
		client.Close()
	}
	b.channels = make(map[string]map[domain.Client]bool)
	b.clients = make(map[domain.Client]string)
}
