package handlers

import (
	"encoding/json"
	"net/http"

	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/pkg/response"
)

// PresenceHandler coordinates HTTP endpoints for staff presence and table locks.
type PresenceHandler struct {
	useCase *usecase.PresenceUseCase
}

// NewPresenceHandler constructs a PresenceHandler.
func NewPresenceHandler(uc *usecase.PresenceUseCase) *PresenceHandler {
	return &PresenceHandler{useCase: uc}
}

// LockPayload defines the JSON body for acquiring/refreshing a table lock.
type LockPayload struct {
	BranchID   string `json:"branch_id"`
	TableID    string `json:"table_id"`
	UserID     string `json:"user_id"`
	UserName   string `json:"user_name"`
	UserRole   string `json:"user_role"`
	TTLSeconds int    `json:"ttl_seconds,omitempty"`
}

// HandleLock processes POST /api/v1/presence/lock.
func (h *PresenceHandler) HandleLock(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var req LockPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&req); err != nil {
		response.Error(w, http.StatusBadRequest, "invalid json payload")
		return
	}

	if req.BranchID == "" || req.TableID == "" || req.UserID == "" {
		response.Error(w, http.StatusBadRequest, "branch_id, table_id, and user_id are required")
		return
	}

	lock, acquired, err := h.useCase.AcquireTableLock(
		r.Context(),
		req.BranchID,
		req.TableID,
		req.UserID,
		req.UserName,
		req.UserRole,
		req.TTLSeconds,
	)

	if err != nil {
		response.Error(w, 503, "table leases temporarily unavailable")
		return
	}
	response.JSON(w, http.StatusOK, map[string]any{
		"acquired": acquired,
		"lock":     lock,
	})
}

// UnlockPayload defines the JSON body for releasing a table lock.
type UnlockPayload struct {
	BranchID string `json:"branch_id"`
	TableID  string `json:"table_id"`
	UserID   string `json:"user_id"`
}

// HandleUnlock processes POST /api/v1/presence/unlock.
func (h *PresenceHandler) HandleUnlock(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var req UnlockPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&req); err != nil {
		response.Error(w, http.StatusBadRequest, "invalid json payload")
		return
	}

	if req.BranchID == "" || req.TableID == "" || req.UserID == "" {
		response.Error(w, http.StatusBadRequest, "branch_id, table_id, and user_id are required")
		return
	}

	released, err := h.useCase.ReleaseTableLock(r.Context(), req.BranchID, req.TableID, req.UserID)
	if err != nil {
		response.Error(w, 503, "table leases temporarily unavailable")
		return
	}

	response.JSON(w, http.StatusOK, map[string]any{
		"released": released,
	})
}

// HandleList processes GET /api/v1/presence?branch_id=...
func (h *PresenceHandler) HandleList(w http.ResponseWriter, r *http.Request) {
	branchID := r.URL.Query().Get("branch_id")
	if branchID == "" {
		response.Error(w, http.StatusBadRequest, "branch_id query parameter is required")
		return
	}

	locks, err := h.useCase.GetActiveBranchLocks(r.Context(), branchID)
	if err != nil {
		response.Error(w, 503, "table leases temporarily unavailable")
		return
	}
	response.JSON(w, http.StatusOK, map[string]any{
		"branch_id": branchID,
		"locks":     locks,
	})
}
