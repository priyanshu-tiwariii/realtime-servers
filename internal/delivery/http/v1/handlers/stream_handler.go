package handlers

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/havren/serva-realtime/pkg/response"
	"github.com/havren/serva-realtime/pkg/sse"
	"github.com/havren/serva-realtime/pkg/validator"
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

	_, ok := w.(http.Flusher)
	if !ok {
		response.Error(w, http.StatusInternalServerError, "streaming unsupported by runtime")
		return
	}
	controller := http.NewResponseController(w)
	write := func(data []byte) error {
		_ = controller.SetWriteDeadline(time.Now().Add(10 * time.Second))
		defer controller.SetWriteDeadline(time.Time{})
		if _, err := w.Write(data); err != nil {
			return err
		}
		return controller.Flush()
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
	if err := write(handshake); err != nil {
		return
	}

	// 5. Uber Resume Protocol: Replay missed events during temporary Wi-Fi/cellular drops
	replayedThrough := int64(0)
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
			if err := write(raw); err != nil {
				return
			}
			replayedThrough = ev.Timestamp
		}
		// Retention is bounded; a reconnect must refresh authoritative state.
		if err := write([]byte("event: resync\ndata: {}\n\n")); err != nil {
			return
		}
	}

	// 6. Adaptive Heartbeat & Keep-Alive Tuning
	// Staff KDS / Waiter screens: 25-second keepalive (always-on displays)
	// Customer phones: 45-second keepalive (Render's timeout is ~100s, saves 65% of write flushes)
	clientType := r.URL.Query().Get("client_type")
	heartbeatDuration := 25 * time.Second
	if clientType == "customer" || strings.HasPrefix(channel, "session:") {
		heartbeatDuration = 45 * time.Second
	} else if clientType == "staff" || strings.HasPrefix(channel, "branch:") {
		heartbeatDuration = 25 * time.Second
	} else if h.heartbeatSecs > 0 {
		heartbeatDuration = time.Duration(h.heartbeatSecs) * time.Second
	}

	ticker := time.NewTicker(heartbeatDuration)
	defer ticker.Stop()
	// Periodic reconnect obtains a fresh grant and authoritative snapshot after missed history.
	lifetime := time.NewTimer(4 * time.Minute)
	defer lifetime.Stop()

	ping := sse.PingBytes()
	ctx := r.Context()
	sendChan := client.SendChannel()
	doneChan := client.DoneChannel()

	for {
		select {
		case <-ctx.Done():
			// Client disconnected, closed browser tab, or network severed
			return
		case <-lifetime.C:
			return
		case <-doneChan:
			return
		case <-ticker.C:
			if err := write(ping); err != nil {
				return
			}
		case msg, ok := <-sendChan:
			if !ok {
				return
			}
			// Events published while replay was fetched may exist in both paths.
			if replayedThrough > 0 && strings.HasPrefix(string(msg), "id: ") {
				line := strings.SplitN(string(msg), "\n", 2)[0]
				id, _ := strconv.ParseInt(strings.TrimPrefix(line, "id: "), 10, 64)
				if id > 0 && id <= replayedThrough {
					continue
				}
			}
			if err := write(msg); err != nil {
				return
			}
		}
	}
}
