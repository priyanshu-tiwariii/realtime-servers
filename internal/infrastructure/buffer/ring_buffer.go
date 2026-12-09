package buffer

import (
	"sync"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
)

const defaultRingCapacity = 50

// RingBuffer implements ports.EventBuffer using in-memory circular ring slices per topic.
type RingBuffer struct {
	mu       sync.RWMutex
	capacity int
	buffers  map[string]*topicBuffer
}

type topicBuffer struct {
	events  []*domain.StreamEvent
	head    int
	touched time.Time
}

var _ ports.EventBuffer = (*RingBuffer)(nil)

// NewRingBuffer initializes the circular event buffer with default capacity per channel.
func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = defaultRingCapacity
	}
	return &RingBuffer{
		capacity: capacity,
		buffers:  make(map[string]*topicBuffer),
	}
}

// Add appends an event to the ring buffer for its topic, maintaining bounded memory.
func (r *RingBuffer) Add(event *domain.StreamEvent) {
	if event == nil || event.Topic == "" {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	buf, exists := r.buffers[event.Topic]
	now := time.Now()
	if !exists {
		// Customer tokens create new topics over time. Bound total topics as well as events.
		if len(r.buffers) >= 4096 {
			var oldestTopic string
			var oldest time.Time
			for topic, events := range r.buffers {
				if len(events.events) == 0 || events.touched.Before(now.Add(-15*time.Minute)) {
					delete(r.buffers, topic)
					continue
				}
				if oldest.IsZero() || events.touched.Before(oldest) {
					oldestTopic = topic
					oldest = events.touched
				}
			}
			if len(r.buffers) >= 4096 {
				delete(r.buffers, oldestTopic)
			}
		}
		buf = &topicBuffer{events: make([]*domain.StreamEvent, 0, r.capacity)}
	}

	if len(buf.events) >= r.capacity {
		buf.events[buf.head] = event
		buf.head = (buf.head + 1) % r.capacity
	} else {
		buf.events = append(buf.events, event)
	}
	buf.touched = now

	r.buffers[event.Topic] = buf
}

// GetSince returns all events recorded after sinceTimestamp in chronological order.
func (r *RingBuffer) GetSince(topic string, sinceTimestamp int64) []*domain.StreamEvent {
	r.mu.RLock()
	defer r.mu.RUnlock()

	buf, exists := r.buffers[topic]
	if !exists || len(buf.events) == 0 {
		return nil
	}

	result := make([]*domain.StreamEvent, 0, len(buf.events))
	for i := range buf.events {
		ev := buf.events[(buf.head+i)%len(buf.events)]
		if ev.Timestamp > sinceTimestamp {
			result = append(result, ev)
		}
	}

	return result
}
