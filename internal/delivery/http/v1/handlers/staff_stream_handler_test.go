package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/delivery/http/v1/middleware"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
)

func TestStaffStreamRejectsSubjectsOverTheirLimit(t *testing.T) {
	b := broker.NewMemoryBroker()
	defer b.Close()
	limiter := NewStreamLimiter(10, 1)
	server := httptest.NewServer(middleware.RequireStaffStreamTicket(testSecret)(NewStaffStreamHandler(usecase.NewStreamUseCase(b, readyListener()), limiter)))
	defer server.Close()
	ticket := staffTicket(testBranchStream, time.Now().Add(time.Minute), "staff:a")
	first, stream := openStream(t, streamURL(server.URL, testBranchStream, ticket, 0))
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first stream rejected: %d", first.StatusCode)
	}
	stream.next()
	second, err := http.Get(streamURL(server.URL, testBranchStream, ticket, 0))
	if err != nil {
		t.Fatal(err)
	}
	defer second.Body.Close()
	if second.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("want 429 for a subject over its stream limit, got %d", second.StatusCode)
	}
}
