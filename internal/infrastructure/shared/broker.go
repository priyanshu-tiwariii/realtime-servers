// Package shared contains Redis adapters. Every instance reads the stream independently.
package shared

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/redis/go-redis/v9"
)

// Broker uses a bounded stream for distribution and local queues for socket fanout.
type Broker struct {
	local           *broker.MemoryBroker
	client          *redis.Client
	key             string
	limit           int64
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	healthy         atomic.Bool
	once            sync.Once
	connections     sync.Mutex
	clients         map[domain.Client]struct{}
	presenceChanges chan presenceChange
}

// Redis-generated monotonic numeric IDs preserve the existing SSE wire contract.
// Using explicit stream IDs makes the stream itself the cursor authority.
var appendEvent = redis.NewScript(`
local now = redis.call('TIME')
local id = tonumber(now[1])*1000 + math.floor(tonumber(now[2])/1000)
local last = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)
if #last > 0 then
 local previous = tonumber(string.match(last[1][1], '^(%d+)'))
 if id <= previous then id = previous + 1 end
end
local cursor = string.format('%.0f', id)
redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[2], cursor..'-0', 'event', ARGV[1])
return cursor
`)

func NewBroker(client *redis.Client, local *broker.MemoryBroker, namespace string, limit int64) (*Broker, error) {
	ctx, cancel := context.WithCancel(context.Background())
	b := &Broker{local: local, client: client, key: namespace + ":events", limit: limit, ctx: ctx, cancel: cancel, clients: make(map[domain.Client]struct{}), presenceChanges: make(chan presenceChange, 256)}
	check, done := context.WithTimeout(ctx, 3*time.Second)
	defer done()
	last, err := client.XRevRangeN(check, b.key, "+", "-", 1).Result()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("initialize event stream: %w", err)
	}
	cursor := "0-0"
	if len(last) > 0 {
		cursor = last[0].ID
	}
	b.healthy.Store(true)
	b.wg.Add(1)
	go b.read(cursor)
	b.wg.Add(1)
	go b.refreshPresence()
	return b, nil
}

func (b *Broker) PublishEvent(ctx context.Context, event *domain.StreamEvent) (int, error) {
	if b.ctx.Err() != nil {
		return 0, domain.ErrUnavailable
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return 0, fmt.Errorf("encode event: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cursor, err := appendEvent.Run(ctx, b.client, []string{b.key}, string(raw), b.limit).Text()
	if err != nil {
		b.healthy.Store(false)
		return 0, fmt.Errorf("%w: append event", domain.ErrUnavailable)
	}
	event.Timestamp, _ = strconv.ParseInt(cursor, 10, 64)
	// Delivery is asynchronous. Zero means no synchronous delivery acknowledgement.
	return 0, nil
}

func (b *Broker) Publish(event *domain.StreamEvent) int {
	n, err := b.PublishEvent(b.ctx, event)
	if err != nil {
		log.Printf("[shared-broker] publication failed: %v", err)
	}
	return n
}

func decode(message redis.XMessage) (*domain.StreamEvent, error) {
	raw, ok := message.Values["event"].(string)
	if !ok {
		return nil, fmt.Errorf("missing event")
	}
	var event domain.StreamEvent
	if err := json.Unmarshal([]byte(raw), &event); err != nil {
		return nil, err
	}
	id, err := strconv.ParseInt(strings.SplitN(message.ID, "-", 2)[0], 10, 64)
	event.Timestamp = id
	return &event, err
}

func (b *Broker) read(cursor string) {
	defer b.wg.Done()
	for b.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(b.ctx, 4*time.Second)
		streams, err := b.client.XRead(ctx, &redis.XReadArgs{Streams: []string{b.key, cursor}, Count: 256, Block: time.Second}).Result()
		cancel()
		// Check after the read and before advancing the old cursor. Trimming
		// between a pre-check and XREAD could otherwise silently skip updates.
		if (err == nil || err == redis.Nil) && cursor != "0-0" {
			check, done := context.WithTimeout(b.ctx, 3*time.Second)
			first, checkErr := b.client.XRangeN(check, b.key, "-", "+", 1).Result()
			done()
			if checkErr == nil && (len(first) == 0 || streamNumber(first[0].ID) > streamNumber(cursor)) {
				b.resync()
				if len(first) == 0 {
					cursor = "0-0"
				}
			}
		}
		if err == redis.Nil {
			if !b.healthy.Swap(true) {
				b.resync()
			}
			continue
		}
		if err != nil {
			b.healthy.Store(false)
			select {
			case <-b.ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		if !b.healthy.Swap(true) {
			b.resync()
		}
		for _, stream := range streams {
			for _, message := range stream.Messages {
				event, err := decode(message)
				if err == nil {
					if event.Topic == "_system:resync" {
						b.resync()
					} else {
						b.local.PublishAssigned(event)
					}
				}
				cursor = message.ID
			}
		}
	}
}

func (b *Broker) BroadcastResync() {
	b.Publish(domain.NewStreamEvent("_system:resync", "resync", map[string]any{}))
}

func (b *Broker) resync() {
	for topic := range b.local.Stats().ChannelBreakdown {
		b.local.PublishAssigned(&domain.StreamEvent{Topic: topic, Event: "resync", Payload: map[string]any{}})
	}
}

func streamNumber(id string) int64 {
	n, _ := strconv.ParseInt(strings.SplitN(id, "-", 2)[0], 10, 64)
	return n
}

func (b *Broker) Register(c domain.Client) {
	if b.ctx.Err() != nil {
		c.Close()
		return
	}
	b.local.Register(c)
	if strings.HasPrefix(c.Channel(), "pickup-device:") {
		return
	}
	b.connections.Lock()
	b.clients[c] = struct{}{}
	b.connections.Unlock()
	select {
	case b.presenceChanges <- presenceChange{c, false}:
	default:
	}
}
func (b *Broker) Unregister(c domain.Client) {
	b.local.Unregister(c)
	if strings.HasPrefix(c.Channel(), "pickup-device:") {
		return
	}
	b.connections.Lock()
	delete(b.clients, c)
	b.connections.Unlock()
	select {
	case b.presenceChanges <- presenceChange{c, true}:
	default:
	}
}
func (b *Broker) GetHistory(topic string, since int64) []*domain.StreamEvent {
	ctx, cancel := context.WithTimeout(b.ctx, 3*time.Second)
	defer cancel()
	// Bound reconnect work even when the retained stream is large. A resync
	// follows replay, so clients recover authoritative state beyond this window.
	messages, err := b.client.XRangeN(ctx, b.key, fmt.Sprintf("(%d-0", since), "+", 256).Result()
	if err != nil {
		b.healthy.Store(false)
		return nil
	}
	events := make([]*domain.StreamEvent, 0)
	for _, message := range messages {
		event, err := decode(message)
		if err == nil && event.Topic == topic {
			events = append(events, event)
		}
	}
	return events
}
func (b *Broker) Stats() ports.BrokerStats { return b.local.Stats() }
func (b *Broker) IsHealthy() bool          { return b.healthy.Load() && b.ctx.Err() == nil }
func (b *Broker) Close()                   { b.once.Do(func() { b.cancel(); b.wg.Wait(); b.local.Close() }) }
