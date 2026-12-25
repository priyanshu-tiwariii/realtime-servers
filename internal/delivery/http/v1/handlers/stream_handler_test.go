package handlers

import (
	"bufio"
	"context"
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
)

const (
	testSecret       = "stream-test-key"
	testBranchStream = "branch:11111111-1111-4111-8111-111111111111:kitchen"
	testGuestStream  = "session:22222222-2222-4222-8222-222222222222"
)

type testListener struct{ ready atomic.Bool }

func (*testListener) Start()               {}
func (*testListener) Stop()                {}
func (*testListener) EnsureChannel(string) {}
func (l *testListener) IsConnected() bool  { return l.ready.Load() }
func (*testListener) LastError() string    { return "" }

func readyListener() *testListener {
	l := &testListener{}
	l.ready.Store(true)
	return l
}

// testStore replays a fixed history from a known cursor.
type testStore struct {
	cursor int64
	events []*domain.StreamEvent
}

func (s testStore) Replay(_ context.Context, _ string, afterID int64) ([]*domain.StreamEvent, bool, error) {
	if afterID != s.cursor {
		return nil, false, nil
	}
	return s.events, true, nil
}
func (testStore) Since(context.Context, int64) ([]*domain.StreamEvent, bool, error) {
	return nil, false, nil
}
func (testStore) Get(context.Context, int64) (*domain.StreamEvent, error) { return nil, nil }

func signTicket(scope string, claims map[string]any) string {
	raw, _ := json.Marshal(claims)
	body := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, []byte(testSecret))
	mac.Write([]byte(scope + body))
	return body + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func staffTicket(channel string, expiry time.Time, subject string) string {
	return signTicket("staff-realtime:", map[string]any{"channel": channel, "exp": expiry.Unix(), "sub": subject, "rid": "33333333-3333-4333-8333-333333333333"})
}

func streamURL(base, channel, ticket string, cursor int64) string {
	query := url.Values{"channel": {channel}, "ticket": {ticket}}
	if cursor > 0 {
		query.Set("last_event_id", fmt.Sprint(cursor))
	}
	return base + "?" + query.Encode()
}

type streamReader struct {
	t       *testing.T
	scanner *bufio.Scanner
}

// next returns the next SSE frame as (event, id, data).
func (r streamReader) next() (event, id, data string) {
	r.t.Helper()
	for r.scanner.Scan() {
		line := r.scanner.Text()
		switch {
		case line == "":
			if event != "" {
				return event, id, data
			}
		case strings.HasPrefix(line, "event: "):
			event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "id: "):
			id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "data: "):
			data = strings.TrimPrefix(line, "data: ")
		}
	}
	r.t.Fatalf("stream ended: %v", r.scanner.Err())
	return
}

// nextDurable skips ephemeral frames such as presence.
func (r streamReader) nextDurable() (event, id, data string) {
	r.t.Helper()
	for {
		if event, id, data = r.next(); id != "" {
			return
		}
	}
}

func openStream(t *testing.T, target string) (*http.Response, streamReader) {
	t.Helper()
	res, err := (&http.Client{Timeout: 5 * time.Second}).Get(target)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { res.Body.Close() })
	return res, streamReader{t, bufio.NewScanner(res.Body)}
}

func TestStreamRejectsInvalidGrants(t *testing.T) {
	b := broker.NewMemoryBroker()
	defer b.Close()
	unready := &testListener{}
	staff := middleware.RequireStaffStreamTicket(testSecret)(NewStaffStreamHandler(usecase.NewStreamUseCase(b, unready), nil))
	guest := middleware.RequireStreamTicket(testSecret)(NewStreamHandler(usecase.NewStreamUseCase(b, readyListener()), nil))
	now := time.Now()
	guestTicket := func(channel string) string {
		return signTicket("realtime:", map[string]any{"channel": channel, "exp": now.Add(time.Minute).Unix()})
	}
	for _, tc := range []struct {
		name    string
		handler http.Handler
		channel string
		ticket  string
		want    int
	}{
		{"missing ticket", staff, testBranchStream, "", 401},
		{"guest grant on staff route", staff, testBranchStream, guestTicket(testBranchStream), 401},
		{"ticket for another channel", staff, testBranchStream, staffTicket(testGuestStream, now.Add(time.Minute), ""), 401},
		{"expired", staff, testBranchStream, staffTicket(testBranchStream, now.Add(-time.Second), ""), 401},
		{"longer than five minutes", staff, testBranchStream, staffTicket(testBranchStream, now.Add(10*time.Minute), ""), 401},
		{"guest channel on staff route", staff, testGuestStream, staffTicket(testGuestStream, now.Add(time.Minute), ""), 400},
		{"listener unavailable", staff, testBranchStream, staffTicket(testBranchStream, now.Add(time.Minute), ""), 503},
		{"staff channel on guest route", guest, testBranchStream, guestTicket(testBranchStream), 400},
		{"control topic on guest route", guest, domain.RevocationTopic, guestTicket(domain.RevocationTopic), 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			tc.handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, streamURL("/", tc.channel, tc.ticket, 0), nil))
			if recorder.Code != tc.want {
				t.Fatalf("want status %d, got %d", tc.want, recorder.Code)
			}
		})
	}
}

func TestStreamDeliversDurableEventsWithHeartbeat(t *testing.T) {
	for _, channel := range []string{testBranchStream, "restaurant:11111111-1111-4111-8111-111111111111:orders"} {
		t.Run(channel, func(t *testing.T) {
			b := broker.NewMemoryBroker()
			defer b.Close()
			listener := readyListener()
			handler := NewStaffStreamHandler(usecase.NewStreamUseCase(b, listener), nil)
			handler.heartbeatInterval = 25 * time.Millisecond
			server := httptest.NewServer(middleware.RequireStaffStreamTicket(testSecret)(handler))
			defer server.Close()

			res, stream := openStream(t, streamURL(server.URL, channel, staffTicket(channel, time.Now().Add(time.Minute), "staff:a"), 0))
			if res.StatusCode != 200 {
				t.Fatalf("grant rejected: %d", res.StatusCode)
			}
			event, _, data := stream.next()
			var hello handshake
			if event != "connected" || json.Unmarshal([]byte(data), &hello) != nil || hello.Generation != streamGeneration ||
				hello.Replay != "none" || hello.RenewInMs <= 0 || hello.RenewInMs > int64(time.Minute/time.Millisecond) {
				t.Fatalf("unexpected handshake %s %s", event, data)
			}
			b.Publish(&domain.StreamEvent{ID: 41, Topic: channel, Event: "order.created", Payload: map[string]any{"orderId": "o1"}})
			sawEvent, sawHeartbeat := false, false
			for !sawEvent || !sawHeartbeat {
				event, id, data := stream.next()
				switch event {
				case "order.created":
					sawEvent = id == "41" && strings.Contains(data, `"orderId":"o1"`)
				case "heartbeat":
					sawHeartbeat = true
				}
			}
			listener.ready.Store(false)
			for stream.scanner.Scan() {
				if stream.scanner.Text() == "event: heartbeat" {
					t.Fatal("stream kept sending heartbeats while the database listener was down")
				}
			}
		})
	}
}

func TestReconnectReplaysMissedEventsWithoutDuplicates(t *testing.T) {
	b := broker.NewMemoryBroker()
	defer b.Close()
	missed := []*domain.StreamEvent{
		{ID: 9, Topic: testBranchStream, Event: "order.updated", Payload: map[string]any{"orderId": "late-commit"}},
		{ID: 11, Topic: testBranchStream, Event: "order.created", Payload: map[string]any{"orderId": "missed"}},
	}
	uc := usecase.NewStreamUseCase(b, readyListener()).WithEventStore(testStore{cursor: 10, events: missed})
	server := httptest.NewServer(middleware.RequireStaffStreamTicket(testSecret)(NewStaffStreamHandler(uc, nil)))
	defer server.Close()

	_, stream := openStream(t, streamURL(server.URL, testBranchStream, staffTicket(testBranchStream, time.Now().Add(time.Minute), "staff:a"), 10))
	if event, _, data := stream.next(); event != "connected" || !strings.Contains(data, `"replay":"complete"`) {
		t.Fatalf("unexpected handshake %s %s", event, data)
	}
	for _, want := range []string{"9", "11"} {
		if _, id, _ := stream.nextDurable(); id != want {
			t.Fatalf("replayed id %s, want %s", id, want)
		}
	}
	// The same commit can arrive live while history was being read.
	b.Publish(missed[1])
	b.Publish(&domain.StreamEvent{ID: 12, Topic: testBranchStream, Event: "order.created", Payload: map[string]any{}})
	if _, id, _ := stream.nextDurable(); id != "12" {
		t.Fatalf("expected the next live event, got duplicate or wrong id %s", id)
	}
}

func TestReconnectBeyondHistoryAsksForSnapshot(t *testing.T) {
	b := broker.NewMemoryBroker()
	defer b.Close()
	uc := usecase.NewStreamUseCase(b, readyListener()).WithEventStore(testStore{cursor: 10})
	server := httptest.NewServer(middleware.RequireStaffStreamTicket(testSecret)(NewStaffStreamHandler(uc, nil)))
	defer server.Close()
	_, stream := openStream(t, streamURL(server.URL, testBranchStream, staffTicket(testBranchStream, time.Now().Add(time.Minute), ""), 3))
	if event, _, data := stream.next(); event != "connected" || !strings.Contains(data, `"replay":"gap"`) {
		t.Fatalf("unexpected handshake %s %s", event, data)
	}
}

func TestStreamEndsAtSignedExpiry(t *testing.T) {
	b := broker.NewMemoryBroker()
	defer b.Close()
	server := httptest.NewServer(middleware.RequireStaffStreamTicket(testSecret)(NewStaffStreamHandler(usecase.NewStreamUseCase(b, readyListener()), nil)))
	defer server.Close()
	expiry := time.Unix(time.Now().Unix()+2, 0)
	res, stream := openStream(t, streamURL(server.URL, testBranchStream, staffTicket(testBranchStream, expiry, ""), 0))
	if res.StatusCode != 200 {
		t.Fatalf("grant rejected: %d", res.StatusCode)
	}
	for stream.scanner.Scan() {
	}
	if end := time.Now(); end.Before(expiry.Add(-100*time.Millisecond)) || end.After(expiry.Add(750*time.Millisecond)) {
		t.Fatalf("stream ended at %v, signed expiry was %v", end, expiry)
	}
}

func TestRevocationClosesOnlyMatchingStreams(t *testing.T) {
	b := broker.NewMemoryBroker()
	defer b.Close()
	server := httptest.NewServer(middleware.RequireStaffStreamTicket(testSecret)(NewStaffStreamHandler(usecase.NewStreamUseCase(b, readyListener()), nil)))
	defer server.Close()
	expiry := time.Now().Add(time.Minute)
	_, revoked := openStream(t, streamURL(server.URL, testBranchStream, staffTicket(testBranchStream, expiry, "staff:55555555-5555-4555-8555-555555555555"), 0))
	_, kept := openStream(t, streamURL(server.URL, testBranchStream, staffTicket(testBranchStream, expiry, "staff:66666666-6666-4666-8666-666666666666"), 0))
	revoked.next()
	kept.next()

	started := time.Now()
	b.Publish(&domain.StreamEvent{ID: 50, Topic: domain.RevocationTopic, Event: "access.revoked",
		Payload: map[string]any{"scope": "staff", "id": "55555555-5555-4555-8555-555555555555"}})
	for revoked.scanner.Scan() {
		if strings.Contains(revoked.scanner.Text(), "access.revoked") {
			t.Fatal("control events must never reach clients")
		}
	}
	if time.Since(started) > time.Second {
		t.Fatal("revoked stream was not closed immediately")
	}
	b.Publish(&domain.StreamEvent{ID: 51, Topic: testBranchStream, Event: "order.created", Payload: map[string]any{}})
	if _, id, _ := kept.nextDurable(); id != "51" {
		t.Fatalf("unrelated stream lost delivery, got id %s", id)
	}
}

func TestStreamLimiterBoundsSubjectsAndTotal(t *testing.T) {
	limiter := NewStreamLimiter(3, 2)
	releaseA, ok := limiter.Acquire("staff:a")
	if !ok {
		t.Fatal("first stream rejected")
	}
	if _, ok := limiter.Acquire("staff:a"); !ok {
		t.Fatal("second device rejected")
	}
	if _, ok := limiter.Acquire("staff:a"); ok {
		t.Fatal("per-subject cap not enforced")
	}
	if _, ok := limiter.Acquire(""); !ok {
		t.Fatal("guest stream rejected below total")
	}
	if _, ok := limiter.Acquire(""); ok {
		t.Fatal("total cap not enforced")
	}
	releaseA()
	releaseA()
	if _, ok := limiter.Acquire("staff:a"); !ok {
		t.Fatal("released slot was not reusable")
	}
	if _, ok := limiter.Acquire("staff:b"); ok {
		t.Fatal("double release must not free two slots")
	}
}
