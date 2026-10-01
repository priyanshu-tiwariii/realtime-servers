package domain

import "time"

type PriorityLevel string

const (
	PriorityNormal   PriorityLevel = "normal"
	PriorityHigh     PriorityLevel = "high"
	PriorityCritical PriorityLevel = "critical"
)

// StreamEvent represents a real-time event entity flowing through the system.
type StreamEvent struct {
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
		Timestamp: time.Now().UnixMilli(),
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
		Timestamp:      time.Now().UnixMilli(),
		Priority:       PriorityCritical,
		Sound:          sound,
		VibratePattern: vibratePattern,
		RequireAck:     true,
	}
}
