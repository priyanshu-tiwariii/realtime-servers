package handlers

import (
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/havren/thaliq-realtime/internal/application/usecase"
	"github.com/havren/thaliq-realtime/internal/infrastructure/broker"
	"github.com/havren/thaliq-realtime/pkg/response"
	"github.com/havren/thaliq-realtime/pkg/sse"
	"github.com/havren/thaliq-realtime/pkg/validator"
)

// StreamHandler manages Server-Sent Events (SSE) connections.
type StreamHandler struct {
	useCase       *usecase.StreamUseCase
	heartbeatSecs int
}

// NewStreamHandler constructs a StreamHandler.
func NewStreamHandler(uc *usecase.StreamUseCase, heartbeatSecs int) *StreamHandler {
	return &StreamHandler{
		useCase:       uc,
		heartbeatSecs: heartbeatSecs,
	}
}

// ServeHTTP establishes and maintains persistent SSE stream connections.
func (h *StreamHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	channel := r.URL.Query().Get("channel")
	if err := validator.ValidateChannel(channel); err != nil {
		response.Error(w, http.StatusBadRequest, err.Error())
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		response.Error(w, http.StatusInternalServerError, "streaming unsupported by runtime")
		return
	}

	// 1. Extract Last-Event-ID for delta sync (Uber Resume Protocol)
	lastEventIDStr := r.Header.Get("Last-Event-ID")
	if lastEventIDStr == "" {
		lastEventIDStr = r.URL.Query().Get("last_event_id")
	}
	var lastEventID int64
	if lastEventIDStr != "" {
		lastEventID, _ = strconv.ParseInt(lastEventIDStr, 10, 64)
	}

	// 2. Set W3C compliant SSE headers
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform, no-store")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	// 3. Create and register domain client
	client := broker.NewSSEClient(channel, r.RemoteAddr)
	h.useCase.Subscribe(client)
	defer h.useCase.Unsubscribe(client)

	// 4. Send initial handshake
	handshake := sse.FormatHandshake(channel, time.Now().UnixMilli())
	if _, err := w.Write(handshake); err != nil {
		return
	}
	flusher.Flush()

	// 5. Uber Resume Protocol: Replay missed events during temporary Wi-Fi/cellular drops
	if lastEventID > 0 {
		missedEvents := h.useCase.GetMissedEvents(channel, lastEventID)
		for _, ev := range missedEvents {
			raw := sse.EncodeEventWithMeta(
				ev.Timestamp,
				ev.Event,
				string(ev.Priority),
				ev.Sound,
				ev.VibratePattern,
				ev.RequireAck,
				ev.Payload,
			)
			if _, err := w.Write(raw); err != nil {
				return
			}
		}
		if len(missedEvents) > 0 {
			flusher.Flush()
		}
	}

	// Keep-alive heartbeat ticker to prevent proxy or edge timeouts
	ticker := time.NewTicker(time.Duration(h.heartbeatSecs) * time.Second)
	defer ticker.Stop()

	ping := sse.PingBytes()
	ctx := r.Context()
	sendChan := client.SendChannel()
	doneChan := client.DoneChannel()

	for {
		select {
		case <-ctx.Done():
			// Client disconnected, closed browser tab, or network severed
			return
		case <-doneChan:
			return
		case <-ticker.C:
			if _, err := w.Write(ping); err != nil {
				return
			}
			flusher.Flush()
		case msg, ok := <-sendChan:
			if !ok {
				return
			}
			if _, err := w.Write(msg); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}
