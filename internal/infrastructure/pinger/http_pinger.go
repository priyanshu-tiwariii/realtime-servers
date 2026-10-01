package pinger

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/havren/thaliq-realtime/internal/application/ports"
)

// HTTPPinger implements ports.KeepAlivePinger via periodic HTTP requests.
type HTTPPinger struct {
	targetURL string
	interval  time.Duration
	client    *http.Client
	ctx       context.Context
	cancel    context.CancelFunc
}

var _ ports.KeepAlivePinger = (*HTTPPinger)(nil)

// NewHTTPPinger initializes the keepalive pinger adapter.
func NewHTTPPinger(targetURL string, intervalSecs int) *HTTPPinger {
	ctx, cancel := context.WithCancel(context.Background())
	return &HTTPPinger{
		targetURL: strings.TrimRight(targetURL, "/"),
		interval:  time.Duration(intervalSecs) * time.Second,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
		ctx:    ctx,
		cancel: cancel,
	}
}

func (p *HTTPPinger) Start() {
	if p.targetURL == "" {
		log.Println("[pinger] SELF_PING_URL not provided. Render sleep bypass inactive.")
		return
	}

	endpoint := fmt.Sprintf("%s/health", p.targetURL)
	log.Printf("[pinger] Keepalive pinger active -> %s every %v", endpoint, p.interval)

	go func() {
		ticker := time.NewTicker(p.interval)
		defer ticker.Stop()

		for {
			select {
			case <-p.ctx.Done():
				log.Println("[pinger] Keepalive pinger halted.")
				return
			case <-ticker.C:
				p.ping(endpoint)
			}
		}
	}()
}

func (p *HTTPPinger) ping(endpoint string) {
	start := time.Now()
	req, err := http.NewRequestWithContext(p.ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		log.Printf("[pinger] Request creation failed: %v", err)
		return
	}

	req.Header.Set("User-Agent", "Thaliq-KeepAlive/2.0")

	resp, err := p.client.Do(req)
	if err != nil {
		log.Printf("[pinger] Ping failed (%v): %v", time.Since(start), err)
		return
	}
	defer resp.Body.Close()

	log.Printf("[pinger] Render ping OK (%d) in %v", resp.StatusCode, time.Since(start))
}

func (p *HTTPPinger) Stop() {
	p.cancel()
}
