package handlers

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/havren/serva-realtime/pkg/response"
	"github.com/havren/serva-realtime/pkg/sse"
	"github.com/havren/serva-realtime/pkg/validator"
)

const (
	// Heartbeats stay well inside the client's 26-second liveness deadline and
	// keep mobile NATs and proxies from silently dropping idle streams.
	streamHeartbeatInterval = 15 * time.Second
	// Clients open the next ticket's stream this long before expiry, so renewal
	// overlaps instead of leaving a gap.
	streamRenewalLeadTime = 30 * time.Second
)

// streamGeneration identifies this process. A client renewing onto the same
// generation with a complete replay needs no snapshot reload.
var streamGeneration = func() string {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(fmt.Errorf("initialize stream generation: %w", err))
	}
	return hex.EncodeToString(id[:])
}()

// StreamHandler delivers committed database events over SSE until the signed
// ticket expires. A reconnecting client sends its last event id and receives
// exactly what it missed from the durable log.
type StreamHandler struct {
	useCase           *usecase.StreamUseCase
	allowChannel      func(string) bool
	limiter           *StreamLimiter
	heartbeatInterval time.Duration
}

// NewStreamHandler serves guest channels: order tracking and public menus.
func NewStreamHandler(uc *usecase.StreamUseCase, limiter *StreamLimiter) *StreamHandler {
	return &StreamHandler{useCase: uc, allowChannel: validator.IsGuestChannel, limiter: limiter, heartbeatInterval: streamHeartbeatInterval}
}

type handshake struct {
	Generation string             `json:"generation"`
	RenewInMs  int64              `json:"renewInMs"`
	Replay     ports.ReplayStatus `json:"replay"`
}

func (h *StreamHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	channel := r.URL.Query().Get("channel")
	if !h.allowChannel(channel) {
		response.Error(w, http.StatusBadRequest, "invalid stream channel")
		return
	}
	ctx := r.Context()
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil {
		response.Error(w, http.StatusUnauthorized, "active stream ticket required")
		return
	}
	if !h.useCase.IsReady() {
		response.Error(w, http.StatusServiceUnavailable, "stream not ready")
		return
	}
	claims := domain.ClaimsFromContext(ctx)
	release, admitted := h.limiter.Acquire(claims.Subject)
	if !admitted {
		response.Error(w, http.StatusTooManyRequests, "too many open streams")
		return
	}
	defer release()

	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(deadline); err != nil {
		response.Error(w, http.StatusInternalServerError, "streaming unsupported by runtime")
		return
	}
	defer controller.SetWriteDeadline(time.Time{})
	write := func(frame []byte) bool {
		if ctx.Err() != nil {
			return false
		}
		if _, err := w.Write(frame); err != nil {
			return false
		}
		return controller.Flush() == nil
	}

	// Subscribe before reading history so events committed meanwhile queue up.
	client := broker.NewClaimedSSEClient(channel, r.RemoteAddr, claims)
	h.useCase.Subscribe(client)
	defer h.useCase.Unsubscribe(client)
	missed, status := h.useCase.Replay(ctx, channel, resumeCursor(r))

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform, no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	hello, _ := json.Marshal(handshake{
		Generation: streamGeneration,
		RenewInMs:  max(0, (time.Until(deadline) - streamRenewalLeadTime).Milliseconds()),
		Replay:     status,
	})
	if !write([]byte("event: connected\ndata: " + string(hello) + "\n\n")) {
		return
	}
	replayed := make(map[int64]struct{}, len(missed))
	for _, event := range missed {
		if !write(sse.Encode(event)) {
			return
		}
		replayed[event.ID] = struct{}{}
	}

	ticker := time.NewTicker(h.heartbeatInterval)
	defer ticker.Stop()
	heartbeat := []byte("event: heartbeat\ndata: {}\n\n")
	for {
		select {
		case <-ctx.Done():
			return
		case <-client.DoneChannel():
			return
		case <-ticker.C:
			// Without a database listener this stream would silently go stale;
			// ending it makes the client show the outage and reconnect.
			if !h.useCase.IsReady() || !write(heartbeat) {
				return
			}
		case message := <-client.SendChannel():
			if _, duplicate := replayed[frameID(message)]; duplicate {
				continue
			}
			if !write(message) {
				return
			}
		}
	}
}

func resumeCursor(r *http.Request) int64 {
	raw := r.Header.Get("Last-Event-ID")
	if raw == "" {
		raw = r.URL.Query().Get("last_event_id")
	}
	cursor, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || cursor < 0 {
		return 0
	}
	return cursor
}

// frameID extracts the durable id from an encoded SSE frame, or 0.
func frameID(frame []byte) int64 {
	line, _, _ := strings.Cut(string(frame), "\n")
	raw, ok := strings.CutPrefix(line, "id: ")
	if !ok {
		return 0
	}
	id, _ := strconv.ParseInt(raw, 10, 64)
	return id
}
