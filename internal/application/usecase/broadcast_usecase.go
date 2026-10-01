package usecase

import (
	"context"
	"strings"

	"github.com/havren/thaliq-realtime/internal/application/ports"
	"github.com/havren/thaliq-realtime/internal/domain"
)

// BroadcastUseCase coordinates the validation and sub-millisecond distribution of events.
type BroadcastUseCase struct {
	broker ports.EventBroker
}

// NewBroadcastUseCase constructs the broadcast use case with injected broker.
func NewBroadcastUseCase(broker ports.EventBroker) *BroadcastUseCase {
	return &BroadcastUseCase{
		broker: broker,
	}
}

// Execute validates and dispatches the broadcast event across all subscribers.
func (uc *BroadcastUseCase) Execute(ctx context.Context, topic, event string, payload any) (int, int64, error) {
	trimmedTopic := strings.TrimSpace(topic)
	if trimmedTopic == "" {
		return 0, 0, domain.ErrTopicRequired
	}

	trimmedEvent := strings.TrimSpace(event)
	if trimmedEvent == "" {
		trimmedEvent = "message"
	}

	streamEvent := domain.NewStreamEvent(trimmedTopic, trimmedEvent, payload)
	delivered := uc.broker.Publish(streamEvent)

	return delivered, streamEvent.Timestamp, nil
}
