package buffer

import (
	"github.com/havren/serva-realtime/internal/domain"
	"testing"
)

func TestReplayChronologicalAfterWrap(t *testing.T) {
	r := NewRingBuffer(3)
	for i := int64(1); i <= 10; i++ {
		r.Add(&domain.StreamEvent{Topic: "test", Timestamp: i})
	}
	events := r.GetSince("test", 8)
	if len(events) != 2 || events[0].Timestamp != 9 || events[1].Timestamp != 10 {
		t.Fatalf("incorrect replay: %+v", events)
	}
}
func TestSteadyStateRingDoesNotAllocate(t *testing.T) {
	r := NewRingBuffer(1)
	ev := &domain.StreamEvent{Topic: "test", Timestamp: 1}
	for i := 0; i < 3; i++ {
		r.Add(ev)
	}
	if allocations := testing.AllocsPerRun(100, func() { r.Add(ev) }); allocations != 0 {
		t.Fatalf("steady-state allocations: %v", allocations)
	}
}
