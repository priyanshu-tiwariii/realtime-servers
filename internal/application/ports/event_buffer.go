package ports

import "github.com/havren/thaliq-realtime/internal/domain"

// EventBuffer defines the contract for storing and querying a bounded history of events per topic.
type EventBuffer interface {
	// Add appends an event to the topic's circular ring buffer.
	Add(event *domain.StreamEvent)
	// GetSince retrieves all events stored for the topic that occurred after sinceTimestamp.
	GetSince(topic string, sinceTimestamp int64) []*domain.StreamEvent
}
