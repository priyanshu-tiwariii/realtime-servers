package handlers

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/pkg/response"
)

// BroadcastPayload represents the incoming JSON contract for broadcast events.
type BroadcastPayload struct {
	Topic   string `json:"topic"`
	Event   string `json:"event"`
	Payload any    `json:"payload"`
}

// BroadcastHandler processes server-to-server broadcast dispatches.
type BroadcastHandler struct {
	useCase *usecase.BroadcastUseCase
}

// NewBroadcastHandler constructs a BroadcastHandler.
func NewBroadcastHandler(uc *usecase.BroadcastUseCase) *BroadcastHandler {
	return &BroadcastHandler{useCase: uc}
}

// ServeHTTP handles broadcast POST requests.
func (h *BroadcastHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var req BroadcastPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&req); err != nil {
		response.Error(w, http.StatusBadRequest, "invalid json payload")
		return
	}

	delivered, timestamp, err := h.useCase.Execute(r.Context(), req.Topic, req.Event, req.Payload)
	if err != nil {
		if errors.Is(err, domain.ErrUnavailable) {
			response.Error(w, http.StatusServiceUnavailable, "realtime temporarily unavailable; refresh state and retry")
			return
		}
		response.Error(w, http.StatusBadRequest, err.Error())
		return
	}

	response.Success(w, map[string]any{
		"delivered": delivered,
		"timestamp": timestamp,
	})
}
