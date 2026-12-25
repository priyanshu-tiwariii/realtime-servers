package ports

import (
	"context"

	"github.com/havren/serva-realtime/internal/domain"
)

// ReplayStatus tells a reconnecting client whether its gap was fully replayed.
type ReplayStatus string

const (
	// ReplayNone means the client sent no cursor and must load a fresh snapshot.
	ReplayNone ReplayStatus = "none"
	// ReplayComplete means every event after the cursor was replayed.
	ReplayComplete ReplayStatus = "complete"
	// ReplayGap means history could not cover the gap; the client must load a snapshot.
	ReplayGap ReplayStatus = "gap"
)

// EventStore reads the durable database event log.
type EventStore interface {
	// Replay returns a topic's events around and after the cursor so a client
	// can resume without a snapshot. complete is false when history cannot
	// cover the gap. Results may repeat events the client already has.
	Replay(ctx context.Context, topic string, afterID int64) (events []*domain.StreamEvent, complete bool, err error)
	// Since returns events of every topic around and after the cursor, for
	// listener reconnects. complete is false when history cannot cover the gap.
	Since(ctx context.Context, afterID int64) (events []*domain.StreamEvent, complete bool, err error)
	// Get reads one committed event, used when a notification omits the payload.
	Get(ctx context.Context, id int64) (*domain.StreamEvent, error)
}
