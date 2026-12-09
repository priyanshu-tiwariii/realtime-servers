package handlers

import (
	"bufio"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/delivery/http/v1/middleware"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/havren/serva-realtime/internal/infrastructure/buffer"
)

const staffTestChannel = "branch:11111111-1111-4111-8111-111111111111:kitchen"
const staffTestSecret = "staff-stream-test-key"

type staffTestListener struct {
	streamListener
	ready atomic.Bool
}

func (l *staffTestListener) IsConnected() bool { return l.ready.Load() }

func staffTestTicket(scope, channel string, expiry time.Time) string {
	body := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"channel":%q,"exp":%d}`, channel, expiry.Unix())))
	mac := hmac.New(sha256.New, []byte(staffTestSecret))
	mac.Write([]byte(scope + body))
	return body + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func staffTestURL(baseURL, channel, ticket string) string {
	query := url.Values{"channel": {channel}, "ticket": {ticket}}
	return baseURL + "?" + query.Encode()
}

func TestStaffStreamRejectsUnauthorizedOrUnreadyRequests(t *testing.T) {
	b := broker.NewMemoryBroker(buffer.NewRingBuffer(50))
	defer b.Close()
	handler := middleware.RequireStaffStreamTicket(staffTestSecret)(
		NewStaffStreamHandler(usecase.NewStreamUseCase(b, &staffTestListener{})),
	)
	now := time.Now()
	const customer = "session:remote-session-token"
	for _, tc := range []struct {
		name, channel, ticket string
		want                  int
	}{
		{"missing", staffTestChannel, "", 401},
		{"old signature scope", staffTestChannel, staffTestTicket("realtime:", staffTestChannel, now.Add(25*time.Second)), 401},
		{"mismatch", staffTestChannel, staffTestTicket("staff-realtime:", customer, now.Add(25*time.Second)), 401},
		{"expired", staffTestChannel, staffTestTicket("staff-realtime:", staffTestChannel, now.Add(-time.Second)), 401},
		{"overlong", staffTestChannel, staffTestTicket("staff-realtime:", staffTestChannel, now.Add(time.Minute)), 401},
		{"non-staff channel", customer, staffTestTicket("staff-realtime:", customer, now.Add(25*time.Second)), 400},
		{"listener unavailable", staffTestChannel, staffTestTicket("staff-realtime:", staffTestChannel, now.Add(25*time.Second)), 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, staffTestURL("/", tc.channel, tc.ticket), nil))
			if recorder.Code != tc.want {
				t.Fatalf("want status %d, got %d", tc.want, recorder.Code)
			}
		})
	}
}

func TestStaffStreamHeartbeatAndInvalidation(t *testing.T) {
	b := broker.NewMemoryBroker(buffer.NewRingBuffer(50))
	defer b.Close()
	listener := &staffTestListener{}
	listener.ready.Store(true)
	handler := NewStaffStreamHandler(usecase.NewStreamUseCase(b, listener))
	handler.heartbeatInterval = 25 * time.Millisecond
	server := httptest.NewServer(middleware.RequireStaffStreamTicket(staffTestSecret)(handler))
	defer server.Close()

	client := &http.Client{Timeout: 2 * time.Second}
	ticket := staffTestTicket("staff-realtime:", staffTestChannel, time.Now().Add(30*time.Second))
	res, err := client.Get(staffTestURL(server.URL, staffTestChannel, ticket))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("staff grant rejected: %d", res.StatusCode)
	}
	scanner := bufio.NewScanner(res.Body)
	if !scanner.Scan() || scanner.Text() != "event: connected" || !scanner.Scan() {
		t.Fatal("missing connected handshake")
	}
	var hello struct {
		Generation string `json:"generation"`
		RenewInMs  int64  `json:"renewInMs"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(scanner.Text(), "data: ")), &hello); err != nil ||
		hello.Generation != staffStreamGeneration || hello.RenewInMs <= 0 || hello.RenewInMs > 24_000 {
		t.Fatalf("unexpected handshake: %s", scanner.Text())
	}
	event := domain.NewStreamEvent(staffTestChannel, "order.created", map[string]any{"orderId": "test-order"})
	b.Publish(event)
	sawEvent, sawHeartbeat := false, false
	for scanner.Scan() {
		switch scanner.Text() {
		case fmt.Sprintf("id: %d", event.Timestamp):
			sawEvent = true
		case "event: heartbeat":
			sawHeartbeat = true
		}
		if sawEvent && sawHeartbeat {
			listener.ready.Store(false)
			break
		}
	}
	for scanner.Scan() {
		if scanner.Text() == "event: heartbeat" {
			t.Fatal("relay sent a heartbeat while the database listener was unavailable")
		}
	}
	if !sawEvent || !sawHeartbeat || scanner.Err() != nil {
		t.Fatalf("event=%t heartbeat=%t disconnect=%v", sawEvent, sawHeartbeat, scanner.Err())
	}
}

func TestStaffStreamEndsAtSignedExpiry(t *testing.T) {
	b := broker.NewMemoryBroker(buffer.NewRingBuffer(50))
	defer b.Close()
	listener := &staffTestListener{}
	listener.ready.Store(true)
	server := httptest.NewServer(middleware.RequireStaffStreamTicket(staffTestSecret)(
		NewStaffStreamHandler(usecase.NewStreamUseCase(b, listener)),
	))
	defer server.Close()
	expiry := time.Unix(time.Now().Unix()+2, 0)
	client := &http.Client{Timeout: 4 * time.Second}
	ticket := staffTestTicket("staff-realtime:", staffTestChannel, expiry)
	res, err := client.Get(staffTestURL(server.URL, staffTestChannel, ticket))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("staff grant rejected: %d", res.StatusCode)
	}
	scanner := bufio.NewScanner(res.Body)
	for scanner.Scan() {
		if scanner.Text() == "event: heartbeat" {
			t.Fatal("stream remained open past its signed deadline")
		}
	}
	if end := time.Now(); end.Before(expiry.Add(-100*time.Millisecond)) || end.After(expiry.Add(750*time.Millisecond)) {
		t.Fatalf("stream ended at %v, signed expiry was %v (read error: %v)", end, expiry, scanner.Err())
	}
}
