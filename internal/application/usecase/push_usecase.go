package usecase

import (
	"github.com/havren/thaliq-realtime/internal/application/ports"
)

// PushUseCase orchestrates asynchronous web push notifications.
type PushUseCase struct {
	dispatcher ports.PushDispatcher
}

// NewPushUseCase constructs a PushUseCase with injected dispatcher.
func NewPushUseCase(dispatcher ports.PushDispatcher) *PushUseCase {
	return &PushUseCase{
		dispatcher: dispatcher,
	}
}

// DispatchBatch submits a collection of push notifications to the background worker pool.
// Returns immediately in < 0.5ms with count of enqueued tasks.
func (uc *PushUseCase) DispatchBatch(jobs []ports.PushJob) int {
	enqueued := 0
	for _, job := range jobs {
		if uc.dispatcher.Enqueue(job) {
			enqueued++
		}
	}
	return enqueued
}

// GetStats returns active worker and throughput metrics.
func (uc *PushUseCase) GetStats() ports.PushStats {
	return uc.dispatcher.Stats()
}
