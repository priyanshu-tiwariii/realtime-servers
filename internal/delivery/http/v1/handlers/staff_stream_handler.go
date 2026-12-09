package handlers

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/havren/serva-realtime/pkg/response"
	"github.com/havren/serva-realtime/pkg/validator"
)

const (
	staffHeartbeatInterval = 10 * time.Second
	staffRenewalLeadTime   = 6 * time.Second
)

var staffStreamGeneration = func() string {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(fmt.Errorf("initialize staff stream generation: %w", err))
	}
	return hex.EncodeToString(id[:])
}()

// StaffStreamHandler delivers database invalidations until the signed grant expires.
type StaffStreamHandler struct {
	useCase           *usecase.StreamUseCase
	heartbeatInterval time.Duration
}

func NewStaffStreamHandler(uc *usecase.StreamUseCase) *StaffStreamHandler {
	return &StaffStreamHandler{useCase: uc, heartbeatInterval: staffHeartbeatInterval}
}

func (h *StaffStreamHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	channel := r.URL.Query().Get("channel")
	if !strings.HasPrefix(channel, "branch:") || strings.TrimSpace(channel) != channel || validator.ValidateChannel(channel) != nil {
		response.Error(w, http.StatusBadRequest, "invalid staff channel")
		return
	}
	ctx := r.Context()
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil {
		response.Error(w, http.StatusUnauthorized, "active staff stream grant required")
		return
	}
	if !h.useCase.IsReady() {
		response.Error(w, http.StatusServiceUnavailable, "staff stream not ready")
		return
	}

	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(deadline); err != nil {
		response.Error(w, http.StatusInternalServerError, "streaming unsupported by runtime")
		return
	}
	defer controller.SetWriteDeadline(time.Time{})

	write := func(frame []byte) bool {
		if ctx.Err() != nil || !h.useCase.IsReady() {
			return false
		}
		if _, err := w.Write(frame); err != nil {
			return false
		}
		return controller.Flush() == nil
	}

	client := broker.NewSSEClient(channel, r.RemoteAddr)
	h.useCase.Subscribe(client)
	defer h.useCase.Unsubscribe(client)

	if !h.useCase.IsReady() {
		response.Error(w, http.StatusServiceUnavailable, "staff stream not ready")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform, no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	renewInMs := max(0, (time.Until(deadline) - staffRenewalLeadTime).Milliseconds())
	connected := []byte(fmt.Sprintf("event: connected\ndata: {\"generation\":%q,\"renewInMs\":%d}\n\n", staffStreamGeneration, renewInMs))
	if !write(connected) {
		return
	}

	// Staff reload authoritative data on a gap. The broker assigns a single ID
	// to each live event so the client can deduplicate overlapping renewals.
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
			if !write(heartbeat) {
				return
			}
		case message := <-client.SendChannel():
			if !write(message) {
				return
			}
		}
	}
}

func minDeadline(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
