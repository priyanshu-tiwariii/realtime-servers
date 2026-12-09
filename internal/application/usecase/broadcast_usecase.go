package usecase

import (
	"context"
	"strings"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/pkg/validator"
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
	if err := validator.ValidateChannel(trimmedTopic); err != nil {
		return 0, 0, err
	}

	trimmedEvent := strings.TrimSpace(event)
	if trimmedEvent == "" {
		trimmedEvent = "message"
	}
	if len(trimmedEvent) > 64 || strings.ContainsAny(trimmedEvent, "\r\n") {
		return 0, 0, domain.ErrTopicRequired
	}

	streamEvent := domain.NewStreamEvent(trimmedTopic, trimmedEvent, payload)
	if publisher, ok := uc.broker.(ports.ReliablePublisher); ok {
		delivered, err := publisher.PublishEvent(ctx, streamEvent)
		return delivered, streamEvent.Timestamp, err
	}
	delivered := uc.broker.Publish(streamEvent)

	return delivered, streamEvent.Timestamp, nil
}
