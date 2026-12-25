package domain

import (
	"sync/atomic"
	"time"
)

var lastEventID atomic.Int64

// Millisecond-shaped but strictly increasing, including simultaneous publishes.
func NextEventID() int64 {
	for {
		previous := lastEventID.Load()
		next := time.Now().UnixMilli()
		if next <= previous {
			next = previous + 1
		}
		if lastEventID.CompareAndSwap(previous, next) {
			return next
		}
	}
}

type PriorityLevel string

const (
	PriorityNormal   PriorityLevel = "normal"
	PriorityHigh     PriorityLevel = "high"
	PriorityCritical PriorityLevel = "critical"
)

// StreamEvent represents a real-time event entity flowing through the system.
type StreamEvent struct {
	// ID is the durable database event id and the client's resume cursor.
	// Zero marks an ephemeral event (presence, locks, resync) with no SSE id.
	ID             int64         `json:"id,omitempty"`
	Topic          string        `json:"topic"`
	Event          string        `json:"event"`
	Payload        any           `json:"payload"`
	Timestamp      int64         `json:"timestamp"`
	Priority       PriorityLevel `json:"priority,omitempty"`
	Sound          string        `json:"sound,omitempty"`
	VibratePattern []int         `json:"vibrate_pattern,omitempty"`
	RequireAck     bool          `json:"require_ack,omitempty"`
}

// NewStreamEvent creates a normal-priority StreamEvent.
func NewStreamEvent(topic, event string, payload any) *StreamEvent {
	return &StreamEvent{
		Topic:     topic,
		Event:     event,
		Payload:   payload,
		Timestamp: NextEventID(),
		Priority:  PriorityNormal,
	}
}

// NewCriticalEvent creates an urgent StreamEvent requiring immediate audio/haptic acknowledgement.
func NewCriticalEvent(topic, event, sound string, vibratePattern []int, payload any) *StreamEvent {
	if sound == "" {
		sound = "kitchen_siren"
	}
	if len(vibratePattern) == 0 {
		vibratePattern = []int{500, 200, 500, 200, 1000}
	}
	return &StreamEvent{
		Topic:          topic,
		Event:          event,
		Payload:        payload,
		Timestamp:      NextEventID(),
		Priority:       PriorityCritical,
		Sound:          sound,
		VibratePattern: vibratePattern,
		RequireAck:     true,
	}
}
