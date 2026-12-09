package ports

import (
	"context"
	"github.com/havren/serva-realtime/internal/domain"
)

// ReliablePublisher reports shared infrastructure failures to callers.
type ReliablePublisher interface {
	PublishEvent(context.Context, *domain.StreamEvent) (int, error)
}

// BrokerStats encapsulates real-time broker telemetry.
type BrokerStats struct {
	TotalConnections int            `json:"total_connections"`
	ActiveChannels   int            `json:"active_channels"`
	ChannelBreakdown map[string]int `json:"channel_breakdown"`
	UptimeSeconds    int64          `json:"uptime_seconds"`
	Goroutines       int            `json:"goroutines"`
	MemoryAllocMB    float64        `json:"memory_alloc_mb"`
	PublishedEvents  uint64         `json:"published_events"`
	FailedEnqueues   uint64         `json:"failed_enqueues"`
}

// EventBroker defines the port for managing client subscribers and event dispatching.
type EventBroker interface {
	// Register adds a client connection to its designated topic.
	Register(client domain.Client)
	// Unregister removes a client connection safely.
	Unregister(client domain.Client)
	// Publish delivers a domain event to all subscribers of the topic. Returns delivered count.
	Publish(event *domain.StreamEvent) int
	// GetHistory retrieves missed events for delta synchronization during reconnection.
	GetHistory(topic string, sinceTimestamp int64) []*domain.StreamEvent
	// Stats snapshots active connectivity and memory metrics.
	Stats() BrokerStats
	// Close flushes and terminates all client connections.
	Close()
}
