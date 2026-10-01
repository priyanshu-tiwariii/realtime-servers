package handlers

import (
	"net/http"

	"github.com/havren/thaliq-realtime/internal/application/usecase"
	"github.com/havren/thaliq-realtime/pkg/response"
)

// HealthHandler manages liveness and readiness diagnostic endpoints.
type HealthHandler struct {
	useCase *usecase.HealthUseCase
}

// NewHealthHandler constructs a HealthHandler.
func NewHealthHandler(uc *usecase.HealthUseCase) *HealthHandler {
	return &HealthHandler{useCase: uc}
}

// ServeHTTP responds with detailed health and operational metrics.
func (h *HealthHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	report := h.useCase.Execute()
	w.Header().Set("Cache-Control", "no-cache, no-store")
	response.JSON(w, http.StatusOK, report)
}
