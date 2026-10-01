package sse

import (
	"encoding/json"
	"fmt"
)

var (
	pingBytes = []byte(": ping\n\n")
)

// PingBytes returns the standard keep-alive comment buffer.
func PingBytes() []byte {
	return pingBytes
}

// FormatHandshake creates the initial handshake event upon SSE connection.
// The retry directive instructs browser EventSource to reconnect in 2500ms instead of 30-60s.
func FormatHandshake(channel string, timestamp int64) []byte {
	return []byte(fmt.Sprintf("retry: 2500\nevent: connected\ndata: {\"channel\":%q,\"timestamp\":%d}\n\n", channel, timestamp))
}

// EncodeMessage serializes an event payload into standard SSE format:
// id: <id>
// event: <event>
// data: <payload>
// \n\n
func EncodeMessage(id int64, event string, payload any) []byte {
	var payloadBytes []byte
	switch p := payload.(type) {
	case []byte:
		payloadBytes = p
	case string:
		payloadBytes = []byte(p)
	default:
		var err error
		payloadBytes, err = json.Marshal(p)
		if err != nil {
			payloadBytes = []byte("{}")
		}
	}

	return []byte(fmt.Sprintf("id: %d\nevent: %s\ndata: %s\n\n", id, event, payloadBytes))
}

// EncodeEventWithMeta serializes an event with priority, sound, and haptic metadata.
func EncodeEventWithMeta(id int64, event, priority, sound string, vibrate []int, requireAck bool, payload any) []byte {
	envelope := map[string]any{
		"event":     event,
		"timestamp": id,
	}

	if priority != "" {
		envelope["priority"] = priority
	}
	if sound != "" {
		envelope["sound"] = sound
	}
	if len(vibrate) > 0 {
		envelope["vibrate_pattern"] = vibrate
	}
	if requireAck {
		envelope["require_ack"] = true
	}

	// Merge with payload if payload is a map, or place in "data"
	switch p := payload.(type) {
	case map[string]any:
		for k, v := range p {
			envelope[k] = v
		}
	default:
		envelope["data"] = p
	}

	dataBytes, err := json.Marshal(envelope)
	if err != nil {
		dataBytes = []byte("{}")
	}

	return []byte(fmt.Sprintf("id: %d\nevent: %s\ndata: %s\n\n", id, event, dataBytes))
}
