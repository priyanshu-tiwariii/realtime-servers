package handlers

import (
	"sync"

	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/pkg/validator"
)

// NewStaffStreamHandler serves staff and owner channels: branch surfaces and restaurant dashboards.
func NewStaffStreamHandler(uc *usecase.StreamUseCase, limiter *StreamLimiter) *StreamHandler {
	return &StreamHandler{useCase: uc, allowChannel: validator.IsStaffChannel, limiter: limiter, heartbeatInterval: streamHeartbeatInterval}
}

// StreamLimiter bounds open streams so one identity or a reconnect storm
// cannot exhaust a small instance. A nil limiter admits everything.
type StreamLimiter struct {
	mu            sync.Mutex
	total         int
	maxTotal      int
	maxPerSubject int
	perSubject    map[string]int
}

// NewStreamLimiter caps all streams and streams per ticket subject. Guest
// tickets carry no subject and count only toward the total, because many
// guests can share one carrier NAT address.
func NewStreamLimiter(maxTotal, maxPerSubject int) *StreamLimiter {
	return &StreamLimiter{maxTotal: maxTotal, maxPerSubject: maxPerSubject, perSubject: make(map[string]int)}
}

// Acquire admits a stream and returns its release function.
func (l *StreamLimiter) Acquire(subject string) (func(), bool) {
	if l == nil {
		return func() {}, true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.total >= l.maxTotal || (subject != "" && l.perSubject[subject] >= l.maxPerSubject) {
		return nil, false
	}
	l.total++
	if subject != "" {
		l.perSubject[subject]++
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.total--
			if subject == "" {
				return
			}
			if l.perSubject[subject]--; l.perSubject[subject] <= 0 {
				delete(l.perSubject, subject)
			}
		})
	}, true
}
