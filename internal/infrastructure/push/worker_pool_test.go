package push

import (
	"github.com/havren/serva-realtime/internal/application/ports"
	"sync"
	"testing"
)

func TestConcurrentShutdownAndEnqueue(t *testing.T) {
	p := NewWorkerPool(1)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 100; n++ {
				p.Enqueue(ports.PushJob{})
			}
		}()
	}
	p.Close()
	p.Close()
	wg.Wait()
	if p.Enqueue(ports.PushJob{}) {
		t.Fatal("accepted job after shutdown")
	}
}
