package usecase

import (
	"context"
	"log"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
)

// StreamUseCase coordinates client subscription lifecycle.
type StreamUseCase struct {
	broker   ports.EventBroker
	listener ports.DatabaseEventListener
	store    ports.EventStore
}

// NewStreamUseCase constructs a StreamUseCase with broker and listener dependencies.
func NewStreamUseCase(broker ports.EventBroker, listener ports.DatabaseEventListener) *StreamUseCase {
	return &StreamUseCase{
		broker:   broker,
		listener: listener,
	}
}

// IsReady reports whether the relay can receive committed database events.
func (uc *StreamUseCase) IsReady() bool {
	if broker, ok := uc.broker.(interface{ IsHealthy() bool }); ok {
		if !broker.IsHealthy() {
			return false
		}
		if uc.listener.IsConnected() {
			return true
		}
		if standby, ok := uc.listener.(interface{ IsStandingBy() bool }); ok {
			return standby.IsStandingBy()
		}
		return false
	}
	return uc.listener.IsConnected()
}

// Subscribe registers a client with the broker and ensures the database is listening to the channel.
func (uc *StreamUseCase) Subscribe(client domain.Client) {
	// Ensure database LISTEN is active on the channel
	uc.listener.EnsureChannel(client.Channel())
	// Register client in the in-memory broker
	uc.broker.Register(client)
}

// Unsubscribe cleanly deregisters a client from the broker.
func (uc *StreamUseCase) Unsubscribe(client domain.Client) {
	uc.broker.Unregister(client)
}

// WithEventStore enables reconnect replay from the durable event log.
func (uc *StreamUseCase) WithEventStore(store ports.EventStore) *StreamUseCase {
	uc.store = store
	return uc
}

// Replay returns the events a reconnecting client missed after cursor.
// Anything but ReplayComplete means the client must load a fresh snapshot.
func (uc *StreamUseCase) Replay(ctx context.Context, topic string, cursor int64) ([]*domain.StreamEvent, ports.ReplayStatus) {
	if cursor <= 0 {
		return nil, ports.ReplayNone
	}
	if uc.store == nil {
		return nil, ports.ReplayGap
	}
	events, complete, err := uc.store.Replay(ctx, topic, cursor)
	if err != nil {
		log.Printf("[stream] replay unavailable for reconnect: %v", err)
		return nil, ports.ReplayGap
	}
	if !complete {
		return nil, ports.ReplayGap
	}
	return events, ports.ReplayComplete
}

func (uc *StreamUseCase) BranchPresence(branchID string) map[string]bool {
	if broker, ok := uc.broker.(interface{ BranchPresence(string) map[string]bool }); ok {
		return broker.BranchPresence(branchID)
	}
	counts := uc.broker.Stats().ChannelBreakdown
	return map[string]bool{
		"kitchenOnline": counts["branch:"+branchID+":kitchen"] > 0,
		"waiterOnline":  counts["branch:"+branchID+":waiter"] > 0,
		"cashierOnline": counts["branch:"+branchID+":cashier"] > 0,
	}
}
