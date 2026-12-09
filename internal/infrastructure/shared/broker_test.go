package shared

import (
	"context"
	"github.com/alicebob/miniredis/v2"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/havren/serva-realtime/internal/infrastructure/buffer"
	"github.com/redis/go-redis/v9"
	"strings"
	"testing"
	"time"
)

func testBroker(t *testing.T, client *redis.Client) *Broker {
	t.Helper()
	local := broker.NewMemoryBroker(buffer.NewRingBuffer(50))
	local.DisableLocalPresence()
	b, err := NewBroker(client, local, "test", 100)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b
}

func TestTrimmedReaderRequestsResync(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1})
	defer client.Close()
	ctx, cancel := context.WithCancel(context.Background())
	local := broker.NewMemoryBroker(buffer.NewRingBuffer(50))
	local.DisableLocalPresence()
	b := &Broker{local: local, client: client, key: "trim:events", ctx: ctx, cancel: cancel}
	defer b.Close()
	for _, id := range []string{"1000-0", "2000-0"} {
		if err := client.XAdd(ctx, &redis.XAddArgs{Stream: b.key, ID: id, Values: map[string]any{"event": `{"topic":"session:test","event":"update","payload":{}}`}}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.XTrimMaxLen(ctx, b.key, 1).Err(); err != nil {
		t.Fatal(err)
	}
	c := broker.NewSSEClient("session:test", "")
	local.Register(c)
	b.wg.Add(1)
	go b.read("1000-0")
	select {
	case message := <-c.SendChannel():
		if !strings.Contains(string(message), "event: resync") {
			t.Fatalf("missing resync: %s", message)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("trimmed reader never resynced")
	}
}

func TestSharedLeaseUnavailableReturnsOperationErrors(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1, DialTimeout: 50 * time.Millisecond})
	defer client.Close()
	p := NewPresence(client, "test")
	server.Close()
	ctx := context.Background()
	if _, _, err := p.AcquireLockChecked(ctx, domain.TableLock{BranchID: "branch", TableID: "table", UserID: "alice"}, 10); err == nil {
		t.Fatal("acquire did not report outage")
	}
	if _, err := p.ReleaseLockChecked(ctx, "branch", "table", "alice"); err == nil {
		t.Fatal("release did not report outage")
	}
	if _, err := p.GetActiveLocksChecked(ctx, "branch"); err == nil {
		t.Fatal("list did not report outage")
	}
}
func TestReplicasReceiveSameCursorAndReplay(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1})
	defer client.Close()
	a := testBroker(t, client)
	b := testBroker(t, client)
	ca := broker.NewSSEClient("session:test", "")
	cb := broker.NewSSEClient("session:test", "")
	a.Register(ca)
	b.Register(cb)
	event := domain.NewStreamEvent("session:test", "order.updated", map[string]any{"id": "order"})
	if _, err := a.PublishEvent(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*broker.SSEClient{ca, cb} {
		select {
		case <-c.SendChannel():
		case <-time.After(5 * time.Second):
			t.Fatal("replica missed event")
		}
	}
	history := b.GetHistory("session:test", 1)
	if len(history) != 1 || history[0].Timestamp != event.Timestamp {
		t.Fatalf("inconsistent history: %+v", history)
	}
}
func TestSharedLeasesConflictAndExpire(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1})
	defer client.Close()
	a := NewPresence(client, "test")
	b := NewPresence(client, "test")
	lock := domain.TableLock{BranchID: "branch", TableID: "table", UserID: "alice"}
	if _, ok := a.AcquireLock(lock, 10); !ok {
		t.Fatal("initial acquire failed")
	}
	lock.UserID = "bob"
	if existing, ok := b.AcquireLock(lock, 10); ok || existing == nil || existing.UserID != "alice" {
		t.Fatal("conflicting lease granted")
	}
	if b.ReleaseLock("branch", "table", "bob") {
		t.Fatal("non-owner released lease")
	}
	if !a.ReleaseLock("branch", "table", "alice") {
		t.Fatal("owner release failed")
	}
	if _, ok := b.AcquireLock(lock, 10); !ok {
		t.Fatal("new owner acquire failed")
	}
	server.SetTime(time.Now().Add(20 * time.Second))
	if len(a.GetActiveLocks("branch")) != 0 {
		t.Fatal("expired lease still active")
	}
}
func TestSharedPublicationFailsClosed(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1, DialTimeout: 50 * time.Millisecond})
	defer client.Close()
	b := testBroker(t, client)
	server.Close()
	if _, err := b.PublishEvent(context.Background(), domain.NewStreamEvent("session:test", "update", nil)); err == nil {
		t.Fatal("failed publication acknowledged")
	}
}
