package usecase

import (
	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
)

// StreamUseCase coordinates client subscription lifecycle.
type StreamUseCase struct {
	broker   ports.EventBroker
	listener ports.DatabaseEventListener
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

// GetMissedEvents retrieves buffered events that occurred after sinceTimestamp.
func (uc *StreamUseCase) GetMissedEvents(topic string, sinceTimestamp int64) []*domain.StreamEvent {
	if sinceTimestamp <= 0 {
		return nil
	}
	return uc.broker.GetHistory(topic, sinceTimestamp)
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
