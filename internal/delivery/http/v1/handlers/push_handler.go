package handlers

import (
	"encoding/json"
	"net/http"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/pkg/response"
)

// PushDispatchPayload represents the batch push dispatch request contract.
type PushDispatchPayload struct {
	Jobs []ports.PushJob `json:"jobs"`
}

// PushHandler manages HTTP endpoints for offloaded push notification dispatching.
type PushHandler struct {
	useCase *usecase.PushUseCase
}

// NewPushHandler constructs a PushHandler.
func NewPushHandler(uc *usecase.PushUseCase) *PushHandler {
	return &PushHandler{useCase: uc}
}

// ServeHTTP processes POST /api/v1/push/dispatch.
func (h *PushHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var req PushDispatchPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256*1024)).Decode(&req); err != nil {
		response.Error(w, http.StatusBadRequest, "invalid json payload")
		return
	}

	if len(req.Jobs) == 0 {
		response.Error(w, http.StatusBadRequest, "no jobs provided in batch")
		return
	}

	enqueued := h.useCase.DispatchBatch(req.Jobs)

	response.Success(w, map[string]any{
		"enqueued": enqueued,
		"total":    len(req.Jobs),
	})
}

// HandlePushDispatch delegates to ServeHTTP.
func (h *PushHandler) HandlePushDispatch(w http.ResponseWriter, r *http.Request) {
	h.ServeHTTP(w, r)
}
