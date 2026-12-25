package usecase

import (
	"context"
	"errors"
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

func (stubLocalBroker) Register(domain.Client)          {}
func (stubLocalBroker) Unregister(domain.Client)        {}
func (stubLocalBroker) Publish(*domain.StreamEvent) int { return 0 }
func (stubLocalBroker) Stats() ports.BrokerStats        { return ports.BrokerStats{} }
func (stubLocalBroker) Close()                          {}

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

type replayStore struct {
	complete bool
	err      error
}

func (s replayStore) Replay(context.Context, string, int64) ([]*domain.StreamEvent, bool, error) {
	return []*domain.StreamEvent{{ID: 3}}, s.complete, s.err
}
func (replayStore) Since(context.Context, int64) ([]*domain.StreamEvent, bool, error) {
	return nil, false, nil
}
func (replayStore) Get(context.Context, int64) (*domain.StreamEvent, error) { return nil, nil }

func TestReplayStatus(t *testing.T) {
	ctx := context.Background()
	base := func() *StreamUseCase { return NewStreamUseCase(stubLocalBroker{}, stubListener{connected: true}) }
	for _, tc := range []struct {
		name   string
		uc     *StreamUseCase
		cursor int64
		want   ports.ReplayStatus
		events int
	}{
		{"first connect", base().WithEventStore(replayStore{complete: true}), 0, ports.ReplayNone, 0},
		{"no event log", base(), 5, ports.ReplayGap, 0},
		{"history covers gap", base().WithEventStore(replayStore{complete: true}), 2, ports.ReplayComplete, 1},
		{"history pruned", base().WithEventStore(replayStore{}), 2, ports.ReplayGap, 0},
		{"database error", base().WithEventStore(replayStore{complete: true, err: errors.New("down")}), 2, ports.ReplayGap, 0},
	} {
		events, status := tc.uc.Replay(ctx, "session:a", tc.cursor)
		if status != tc.want || len(events) != tc.events {
			t.Errorf("%s: got %s with %d events", tc.name, status, len(events))
		}
	}
}
