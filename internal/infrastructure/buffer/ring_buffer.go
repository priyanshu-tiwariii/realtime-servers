package buffer

import (
	"sync"

	"github.com/havren/thaliq-realtime/internal/application/ports"
	"github.com/havren/thaliq-realtime/internal/domain"
)

const defaultRingCapacity = 50

// RingBuffer implements ports.EventBuffer using in-memory circular ring slices per topic.
type RingBuffer struct {
	mu       sync.RWMutex
	capacity int
	buffers  map[string][]*domain.StreamEvent
}

var _ ports.EventBuffer = (*RingBuffer)(nil)

// NewRingBuffer initializes the circular event buffer with default capacity per channel.
func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = defaultRingCapacity
	}
	return &RingBuffer{
		capacity: capacity,
		buffers:  make(map[string][]*domain.StreamEvent),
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
	if !exists {
		buf = make([]*domain.StreamEvent, 0, r.capacity)
	}

	if len(buf) >= r.capacity {
		// Evict oldest (FIFO)
		buf = append(buf[1:], event)
	} else {
		buf = append(buf, event)
	}

	r.buffers[event.Topic] = buf
}

// GetSince returns all events recorded after sinceTimestamp in chronological order.
func (r *RingBuffer) GetSince(topic string, sinceTimestamp int64) []*domain.StreamEvent {
	r.mu.RLock()
	defer r.mu.RUnlock()

	buf, exists := r.buffers[topic]
	if !exists || len(buf) == 0 {
		return nil
	}

	result := make([]*domain.StreamEvent, 0, len(buf))
	for _, ev := range buf {
		if ev.Timestamp > sinceTimestamp {
			result = append(result, ev)
		}
	}

	return result
}
