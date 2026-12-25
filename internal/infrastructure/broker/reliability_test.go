package broker

import (
	"strings"
	"sync"
	"testing"

	"github.com/havren/serva-realtime/internal/domain"
)

func TestConcurrentPublishesReachSubscriberExactlyOnce(t *testing.T) {
	b := NewMemoryBroker()
	defer b.Close()
	b.DisableLocalPresence()
	c := NewSSEClient("session:test", "test")
	b.Register(c)
	var wg sync.WaitGroup
	for i := 1; i <= 200; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			b.Publish(&domain.StreamEvent{ID: id, Topic: "session:test", Event: "order.updated", Payload: map[string]any{}})
		}(int64(i))
	}
	wg.Wait()
	seen := map[string]bool{}
	for len(seen) < 200 {
		select {
		case frame := <-c.SendChannel():
			for _, line := range strings.Split(string(frame), "\n") {
				if strings.HasPrefix(line, "id: ") {
					if seen[line] {
						t.Fatalf("duplicate delivery of %s", line)
					}
					seen[line] = true
				}
			}
		default:
			t.Fatalf("lost events: got %d of 200", len(seen))
		}
	}
}

func TestEphemeralEventsCarryNoResumeCursor(t *testing.T) {
	b := NewMemoryBroker()
	defer b.Close()
	b.DisableLocalPresence()
	c := NewSSEClient("session:test", "test")
	b.Register(c)
	b.Publish(domain.NewStreamEvent("session:test", "presence", map[string]any{}))
	if frame := string(<-c.SendChannel()); strings.Contains(frame, "id: ") {
		t.Fatalf("ephemeral event must not move the client's cursor: %q", frame)
	}
}

func TestRevocationScopes(t *testing.T) {
	const (
		branch     = "11111111-1111-4111-8111-111111111111"
		restaurant = "22222222-2222-4222-8222-222222222222"
	)
	staff := domain.StreamClaims{Subject: "staff:s1", SessionID: "sess1", RestaurantID: restaurant}
	owner := domain.StreamClaims{Subject: "user:u1", RestaurantID: restaurant}
	for _, tc := range []struct {
		scope, id string
		channel   string
		claims    domain.StreamClaims
		closed    bool
	}{
		{"staff", "s1", "branch:" + branch + ":kitchen", staff, true},
		{"staff", "s2", "branch:" + branch + ":kitchen", staff, false},
		{"staff_session", "sess1", "branch:" + branch + ":kitchen", staff, true},
		{"user", "u1", "restaurant:" + restaurant + ":orders", owner, true},
		{"user", "u1", "branch:" + branch + ":kitchen", staff, false},
		{"branch", branch, "branch:" + branch + ":waiter", staff, true},
		{"branch", branch, "restaurant:" + restaurant + ":orders", owner, false},
		{"restaurant", restaurant, "branch:" + branch + ":kitchen", staff, true},
		{"restaurant", restaurant, "menu:" + restaurant, domain.StreamClaims{}, true},
		{"restaurant", restaurant, "session:33333333-3333-4333-8333-333333333333", domain.StreamClaims{}, false},
		{"bogus", "s1", "branch:" + branch + ":kitchen", staff, false},
	} {
		b := NewMemoryBroker()
		b.DisableLocalPresence()
		c := NewClaimedSSEClient(tc.channel, "test", tc.claims)
		b.Register(c)
		b.Publish(&domain.StreamEvent{ID: 1, Topic: domain.RevocationTopic, Event: "access.revoked", Payload: map[string]any{"scope": tc.scope, "id": tc.id}})
		select {
		case <-c.DoneChannel():
			if !tc.closed {
				t.Errorf("%s %s closed unrelated stream %s", tc.scope, tc.id, tc.channel)
			}
		default:
			if tc.closed {
				t.Errorf("%s %s left stream %s open", tc.scope, tc.id, tc.channel)
			}
		}
		b.Close()
	}
}

func TestSlowConsumerReconnectsInsteadOfDroppingUpdates(t *testing.T) {
	c := NewSSEClient("session:test", "test")
	for i := 0; i < defaultClientBufferSize; i++ {
		if !c.Enqueue([]byte("event")) {
			t.Fatal("buffer filled early")
		}
	}
	if c.Enqueue([]byte("overflow")) {
		t.Fatal("expected backpressure")
	}
	select {
	case <-c.DoneChannel():
	default:
		t.Fatal("slow consumer should reconnect and resync")
	}
}
