package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// Identity values are assigned at insert but become visible at commit, so a
	// slow transaction can publish a lower id after a higher one. Replaying a
	// window before the cursor recovers those events; clients drop duplicates
	// by id. Transactions longer than this window are not expected (statement
	// timeouts are far shorter).
	replayOverlap = 60 * time.Second
	// More missed events than this means a snapshot is cheaper than replay.
	clientReplayLimit   = 500
	listenerReplayLimit = 5000
	storeQueryTimeout   = 3 * time.Second
)

var _ ports.EventStore = (*EventStore)(nil)

// EventStore reads public.realtime_events.
type EventStore struct {
	pool *pgxpool.Pool
}

// NewEventStore opens a small pool. Session or direct connections both work.
func NewEventStore(ctx context.Context, databaseURL string) (*EventStore, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse event store database configuration: %w", err)
	}
	cfg.MaxConns = 3
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open event store pool: %w", err)
	}
	return &EventStore{pool: pool}, nil
}

// Close releases database connections.
func (s *EventStore) Close() { s.pool.Close() }

func (s *EventStore) Replay(ctx context.Context, topic string, afterID int64) ([]*domain.StreamEvent, bool, error) {
	return s.window(ctx, afterID, clientReplayLimit, `
		select id, topic, event, payload from public.realtime_events
		where topic = $1 and created_at >= $2 order by id limit $3`, topic)
}

func (s *EventStore) Since(ctx context.Context, afterID int64) ([]*domain.StreamEvent, bool, error) {
	return s.window(ctx, afterID, listenerReplayLimit, `
		select id, topic, event, payload from public.realtime_events
		where created_at >= $1 order by id limit $2`)
}

func (s *EventStore) Get(ctx context.Context, id int64) (*domain.StreamEvent, error) {
	ctx, cancel := context.WithTimeout(ctx, storeQueryTimeout)
	defer cancel()
	rows, err := s.pool.Query(ctx, `select id, topic, event, payload from public.realtime_events where id = $1`, id)
	if err != nil {
		return nil, fmt.Errorf("read realtime event: %w", err)
	}
	events, err := collectEvents(rows)
	if err != nil {
		return nil, err
	}
	if len(events) == 0 {
		return nil, fmt.Errorf("realtime event %d not found", id)
	}
	return events[0], nil
}

// window reads events committed around and after the cursor. A cursor that is
// no longer retained, or more events than limit, cannot be replayed exactly.
func (s *EventStore) window(ctx context.Context, afterID int64, limit int, query string, topic ...any) ([]*domain.StreamEvent, bool, error) {
	if afterID <= 0 {
		return nil, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, storeQueryTimeout)
	defer cancel()
	var anchor time.Time
	err := s.pool.QueryRow(ctx, `select created_at from public.realtime_events where id = $1`, afterID).Scan(&anchor)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read replay cursor: %w", err)
	}
	args := append(topic, anchor.Add(-replayOverlap), limit+1)
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, false, fmt.Errorf("read replay window: %w", err)
	}
	events, err := collectEvents(rows)
	if err != nil {
		return nil, false, err
	}
	if len(events) > limit {
		return nil, false, nil
	}
	return events, true, nil
}

func collectEvents(rows pgx.Rows) ([]*domain.StreamEvent, error) {
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*domain.StreamEvent, error) {
		event := &domain.StreamEvent{Priority: domain.PriorityNormal}
		var payload map[string]any
		if err := row.Scan(&event.ID, &event.Topic, &event.Event, &payload); err != nil {
			return nil, err
		}
		event.Payload = payload
		return event, nil
	})
	if err != nil {
		return nil, fmt.Errorf("decode realtime events: %w", err)
	}
	return events, nil
}
