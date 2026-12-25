package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
)

type recordingBroker struct {
	events []*domain.StreamEvent
}

func (*recordingBroker) Register(domain.Client)   {}
func (*recordingBroker) Unregister(domain.Client) {}
func (b *recordingBroker) Publish(event *domain.StreamEvent) int {
	b.events = append(b.events, event)
	return 1
}
func (*recordingBroker) Stats() ports.BrokerStats {
	return ports.BrokerStats{ChannelBreakdown: map[string]int{"session:a": 1}}
}
func (*recordingBroker) Close() {}

type fakeStore struct {
	rows     map[int64]*domain.StreamEvent
	since    []*domain.StreamEvent
	complete bool
	err      error
}

func (fakeStore) Replay(context.Context, string, int64) ([]*domain.StreamEvent, bool, error) {
	return nil, false, nil
}
func (s fakeStore) Since(context.Context, int64) ([]*domain.StreamEvent, bool, error) {
	return s.since, s.complete, s.err
}
func (s fakeStore) Get(_ context.Context, id int64) (*domain.StreamEvent, error) {
	if row, ok := s.rows[id]; ok {
		return row, nil
	}
	return nil, errors.New("missing")
}

func newTestListener(store ports.EventStore) (*PostgresListener, *recordingBroker) {
	b := &recordingBroker{}
	return NewPostgresListener("", b, store), b
}

func events(b *recordingBroker) []string {
	var out []string
	for _, ev := range b.events {
		out = append(out, ev.Event)
	}
	return out
}

func TestNotificationsPublishOnceInOrder(t *testing.T) {
	l, b := newTestListener(nil)
	l.handleNotification(`{"id":1,"topic":"session:a","event":"order.created","payload":{"orderId":"o1"}}`)
	l.handleNotification(`{"id":1,"topic":"session:a","event":"order.created","payload":{"orderId":"o1"}}`)
	l.handleNotification(`{"id":2,"topic":"session:a","event":"order.updated"}`)
	if len(b.events) != 2 || b.events[0].ID != 1 || b.events[1].ID != 2 || b.events[1].Payload == nil {
		t.Fatalf("unexpected deliveries: %+v", b.events)
	}
	if l.lastID != 2 {
		t.Fatalf("cursor not advanced: %d", l.lastID)
	}
}

func TestMalformedNotificationsAreIgnored(t *testing.T) {
	l, b := newTestListener(nil)
	for _, raw := range []string{"", "not json", `{"topic":"session:a","event":"x"}`, `{"id":-3,"topic":"session:a"}`} {
		l.handleNotification(raw)
	}
	if len(b.events) != 0 {
		t.Fatalf("malformed notification delivered: %+v", b.events)
	}
}

func TestOversizedNotificationIsReadFromTheLog(t *testing.T) {
	stored := &domain.StreamEvent{ID: 9, Topic: "session:a", Event: "bill.updated", Payload: map[string]any{"big": true}}
	l, b := newTestListener(fakeStore{rows: map[int64]*domain.StreamEvent{9: stored}})
	l.handleNotification(`{"id":9}`)
	if len(b.events) != 1 || b.events[0].Event != "bill.updated" {
		t.Fatalf("oversized event not fetched: %v", events(b))
	}
	l.handleNotification(`{"id":10}`)
	if got := events(b); got[len(got)-1] != "resync" {
		t.Fatalf("unreadable event must force a resync, got %v", got)
	}
}

func TestCatchUpReplaysOrResyncs(t *testing.T) {
	missed := []*domain.StreamEvent{{ID: 5, Topic: "session:a", Event: "order.updated"}, {ID: 6, Topic: "session:a", Event: "order.ready"}}
	l, b := newTestListener(fakeStore{since: missed, complete: true})
	l.catchUp()
	if got := events(b); len(got) != 1 || got[0] != "resync" {
		t.Fatalf("first connect must resync, got %v", got)
	}
	l.lastID = 4
	b.events = nil
	l.catchUp()
	if got := events(b); len(got) != 2 || got[0] != "order.updated" || got[1] != "order.ready" {
		t.Fatalf("missed events not replayed: %v", got)
	}

	for _, store := range []fakeStore{{complete: false}, {err: errors.New("down")}} {
		l, b := newTestListener(store)
		l.lastID = 4
		l.catchUp()
		if got := events(b); len(got) != 1 || got[0] != "resync" {
			t.Fatalf("gap must resync, got %v", got)
		}
	}
}

func TestIDSetEvictsOldest(t *testing.T) {
	s := newIDSet(2)
	if !s.add(1) || !s.add(2) || s.add(1) {
		t.Fatal("duplicate accepted")
	}
	s.add(3)
	if !s.add(1) {
		t.Fatal("oldest id was not evicted")
	}
}
