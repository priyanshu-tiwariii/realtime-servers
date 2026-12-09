package push

import (
	"bytes"
	"context"
	"crypto/tls"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
)

const (
	defaultWorkers   = 20
	defaultQueueSize = 2000
)

// WorkerPool implements ports.PushDispatcher using a bounded goroutine worker pool.
type WorkerPool struct {
	workers        int
	queue          chan ports.PushJob
	client         *http.Client
	deliveredCount atomic.Int64
	failedCount    atomic.Int64
	ctx            context.Context
	cancel         context.CancelFunc
	wg             sync.WaitGroup
	mu             sync.RWMutex
	closed         bool
	closeOnce      sync.Once
}

var _ ports.PushDispatcher = (*WorkerPool)(nil)

// NewWorkerPool initializes the background worker pool.
func NewWorkerPool(workers int) *WorkerPool {
	if workers <= 0 {
		workers = defaultWorkers
	}

	ctx, cancel := context.WithCancel(context.Background())
	pool := &WorkerPool{
		workers: workers,
		queue:   make(chan ports.PushJob, defaultQueueSize),
		client: &http.Client{
			Timeout: 6 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 20,
				IdleConnTimeout:     90 * time.Second,
				TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
			},
		},
		ctx:    ctx,
		cancel: cancel,
	}

	pool.start()
	return pool
}

func (p *WorkerPool) start() {
	for i := 0; i < p.workers; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}
	log.Printf("[push-pool] Initialized %d background push worker goroutines.", p.workers)
}

func (p *WorkerPool) worker(id int) {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			return
		case job, ok := <-p.queue:
			if !ok {
				return
			}
			p.dispatchJob(job)
		}
	}
}

func (p *WorkerPool) dispatchJob(job ports.PushJob) {
	if job.Endpoint == "" {
		return
	}

	ctx, cancel := context.WithTimeout(p.ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, job.Endpoint, bytes.NewBufferString(job.Payload))
	if err != nil {
		p.failedCount.Add(1)
		return
	}

	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("TTL", "3600")
	req.Header.Set("Urgency", "high")

	resp, err := p.client.Do(req)
	if err != nil {
		p.failedCount.Add(1)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		p.deliveredCount.Add(1)
	} else {
		p.failedCount.Add(1)
	}
}

func (p *WorkerPool) Enqueue(job ports.PushJob) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return false
	}
	select {
	case <-p.ctx.Done():
		return false
	case p.queue <- job:
		return true
	default:
		// Saturated queue: drop or log warning rather than blocking serverless caller
		p.failedCount.Add(1)
		return false
	}
}

func (p *WorkerPool) Stats() ports.PushStats {
	return ports.PushStats{
		ActiveWorkers:  p.workers,
		QueueLength:    len(p.queue),
		TotalDelivered: p.deliveredCount.Load(),
		TotalFailed:    p.failedCount.Load(),
	}
}

func (p *WorkerPool) Close() {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.queue)
		p.mu.Unlock()
		deadline := time.AfterFunc(5*time.Second, p.cancel)
		p.wg.Wait()
		deadline.Stop()
		p.cancel()
		p.client.CloseIdleConnections()
		log.Println("[push-pool] Push worker pool halted (drain deadline: 5s).")
	})
}
