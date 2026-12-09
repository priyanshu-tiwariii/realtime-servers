package usecase

import (
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
)

// HealthReport encapsulates runtime diagnostics and subsystem states.
type HealthReport struct {
	Status    string            `json:"status"`
	Timestamp int64             `json:"timestamp"`
	Database  DatabaseHealth    `json:"database"`
	Metrics   ports.BrokerStats `json:"metrics"`
}

// DatabaseHealth reports connection status to PostgreSQL.
type DatabaseHealth struct {
	Connected bool   `json:"connected"`
	LastError string `json:"last_error,omitempty"`
}

// HealthUseCase generates real-time system diagnostics.
type HealthUseCase struct {
	broker   ports.EventBroker
	listener ports.DatabaseEventListener
}

// NewHealthUseCase constructs a HealthUseCase.
func NewHealthUseCase(broker ports.EventBroker, listener ports.DatabaseEventListener) *HealthUseCase {
	return &HealthUseCase{
		broker:   broker,
		listener: listener,
	}
}

// Execute performs health checks and compiles a diagnostic report.
func (uc *HealthUseCase) Execute() HealthReport {
	dbConnected := uc.listener.IsConnected()
	lastErr := uc.listener.LastError()

	status := "ok"
	if !dbConnected && lastErr != "" {
		status = "degraded"
	}
	if broker, ok := uc.broker.(interface{ IsHealthy() bool }); ok && !broker.IsHealthy() {
		status = "degraded"
	}

	return HealthReport{
		Status:    status,
		Timestamp: time.Now().UnixMilli(),
		Database: DatabaseHealth{
			Connected: dbConnected,
			LastError: lastErr,
		},
		Metrics: uc.broker.Stats(),
	}
}
