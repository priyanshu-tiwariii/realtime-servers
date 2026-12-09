package usecase

import (
	"testing"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
)

type stubListener struct {
	connected  bool
	standingBy bool
}

func (l stubListener) Start()               {}
func (l stubListener) Stop()                {}
func (l stubListener) EnsureChannel(string) {}
func (l stubListener) IsConnected() bool    { return l.connected }
func (l stubListener) IsStandingBy() bool   { return l.standingBy }
func (l stubListener) LastError() string    { return "" }

type stubLocalBroker struct{}

func (stubLocalBroker) Register(domain.Client)                  {}
func (stubLocalBroker) Unregister(domain.Client)                {}
func (stubLocalBroker) Publish(*domain.StreamEvent) int         { return 0 }
func (stubLocalBroker) GetHistory(string, int64) []*domain.StreamEvent { return nil }
func (stubLocalBroker) Stats() ports.BrokerStats                { return ports.BrokerStats{} }
func (stubLocalBroker) Close()                                  {}

type stubSharedBroker struct {
	stubLocalBroker
	healthy bool
}

func (b stubSharedBroker) IsHealthy() bool { return b.healthy }

func TestStreamUseCaseReadinessAcrossSingleAndSharedModes(t *testing.T) {
	if NewStreamUseCase(stubLocalBroker{}, stubListener{connected: false, standingBy: true}).IsReady() {
		t.Fatal("single-instance mode reported ready without active DB listener")
	}
	if !NewStreamUseCase(stubLocalBroker{}, stubListener{connected: true}).IsReady() {
		t.Fatal("single-instance mode reported unready despite connected listener")
	}
	if !NewStreamUseCase(stubSharedBroker{healthy: true}, stubListener{connected: false, standingBy: true}).IsReady() {
		t.Fatal("shared standby replica with healthy Redis and reachable DB reported unready")
	}
	if NewStreamUseCase(stubSharedBroker{healthy: false}, stubListener{connected: false, standingBy: true}).IsReady() {
		t.Fatal("shared standby replica reported ready while Redis was unhealthy")
	}
	if NewStreamUseCase(stubSharedBroker{healthy: true}, stubListener{connected: false, standingBy: false}).IsReady() {
		t.Fatal("shared replica reported ready when DB was neither connected nor standing by")
	}
}
