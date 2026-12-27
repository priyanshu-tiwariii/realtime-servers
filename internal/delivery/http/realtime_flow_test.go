package http

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/havren/serva-realtime/pkg/config"
)

type testListener struct{}

func (testListener) Start()               {}
func (testListener) Stop()                {}
func (testListener) EnsureChannel(string) {}
func (testListener) IsConnected() bool    { return true }
func (testListener) LastError() string    { return "" }

const (
	flowSecret  = "test-secret"
	flowChannel = "branch:11111111-1111-4111-8111-111111111111:kitchen"
	flowStaffID = "44444444-4444-4444-8444-444444444444"
)

func flowTicket(scope, channel string) string {
	raw := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"channel":%q,"exp":%d,"sub":"staff:%s"}`, channel, time.Now().Unix()+120, flowStaffID)))
	mac := hmac.New(sha256.New, []byte(flowSecret))
	mac.Write([]byte(scope + raw))
	return raw + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func flowServer(t *testing.T) (*httptest.Server, *broker.MemoryBroker) {
	t.Helper()
	b := broker.NewMemoryBroker()
	t.Cleanup(b.Close)
	listener := testListener{}
	server := httptest.NewServer(NewRouter(&RouterDeps{
		Config:        &config.Config{APISecret: flowSecret, AllowedOrigins: []string{"http://localhost"}, MaxStreams: 10, MaxStreamsPerSubject: 4},
		HealthUseCase: usecase.NewHealthUseCase(b, listener), StreamUseCase: usecase.NewStreamUseCase(b, listener),
		BroadcastUseCase: usecase.NewBroadcastUseCase(b),
	}))
	t.Cleanup(server.Close)
	return server, b
}

func openFlowStream(t *testing.T, ctx context.Context, server *httptest.Server, path, ticket string) *http.Response {
	t.Helper()
	request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+path+"?channel="+flowChannel+"&ticket="+ticket, nil)
	stream, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stream.Body.Close() })
	return stream
}

func TestAuthenticatedBroadcastReachesStaffStream(t *testing.T) {
	server, _ := flowServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := openFlowStream(t, ctx, server, "/staff/stream", flowTicket("staff-realtime:", flowChannel))
	if stream.StatusCode != 200 {
		t.Fatalf("stream status %d", stream.StatusCode)
	}
	request, _ := http.NewRequestWithContext(ctx, "POST", server.URL+"/api/v1/broadcast", strings.NewReader(fmt.Sprintf(`{"topic":%q,"event":"order.created","payload":{"orderId":"test-order"}}`, flowChannel)))
	request.Header.Set("Authorization", "Bearer "+flowSecret)
	sent, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	sent.Body.Close()
	if sent.StatusCode != 200 {
		t.Fatalf("broadcast status %d", sent.StatusCode)
	}
	scanner := bufio.NewScanner(stream.Body)
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), `"orderId":"test-order"`) {
			return
		}
	}
	t.Fatalf("event did not reach SSE subscriber: %v", scanner.Err())
}

func TestGrantScopesDoNotCrossRoutes(t *testing.T) {
	server, _ := flowServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if got := openFlowStream(t, ctx, server, "/staff/stream", flowTicket("realtime:", flowChannel)).StatusCode; got != 401 {
		t.Fatalf("guest grant opened a staff stream: %d", got)
	}
	if got := openFlowStream(t, ctx, server, "/stream", flowTicket("staff-realtime:", flowChannel)).StatusCode; got != 401 {
		t.Fatalf("staff grant accepted on the guest route: %d", got)
	}
	if got := openFlowStream(t, ctx, server, "/stream", flowTicket("realtime:", flowChannel)).StatusCode; got != 400 {
		t.Fatalf("staff channel opened on the guest route: %d", got)
	}
}

// Guests connect from restaurants' own domains; staff only from listed origins.
func TestOnlyGuestStreamAcceptsUnlistedOrigins(t *testing.T) {
	server, _ := flowServer(t)
	const guestChannel = "menu:11111111-1111-4111-8111-111111111111"
	for _, tc := range []struct {
		path, scope, channel, want string
		status                     int
	}{
		{"/stream", "realtime:", guestChannel, "https://menu.spice.com", 200},
		{"/staff/stream", "staff-realtime:", flowChannel, "", 200},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+tc.path+"?channel="+tc.channel+"&ticket="+flowTicket(tc.scope, tc.channel), nil)
		request.Header.Set("Origin", "https://menu.spice.com")
		response, err := server.Client().Do(request)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		got := response.Header.Get("Access-Control-Allow-Origin")
		credentials := response.Header.Get("Access-Control-Allow-Credentials")
		cancel()
		response.Body.Close()
		if response.StatusCode != tc.status || got != tc.want || credentials != "" {
			t.Fatalf("%s: status %d, allowed origin %q, credentials %q", tc.path, response.StatusCode, got, credentials)
		}
	}
}

func TestBroadcastCannotForgeRevocations(t *testing.T) {
	server, _ := flowServer(t)
	request, _ := http.NewRequest("POST", server.URL+"/api/v1/broadcast", strings.NewReader(fmt.Sprintf(`{"topic":%q,"event":"access.revoked","payload":{"scope":"staff","id":%q}}`, domain.RevocationTopic, flowStaffID)))
	request.Header.Set("Authorization", "Bearer "+flowSecret)
	sent, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	sent.Body.Close()
	if sent.StatusCode == 200 {
		t.Fatal("the HTTP broadcast API must not reach the database-only control topic")
	}
}

func TestRevocationEndsStaffStream(t *testing.T) {
	server, b := flowServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := openFlowStream(t, ctx, server, "/staff/stream", flowTicket("staff-realtime:", flowChannel))
	scanner := bufio.NewScanner(stream.Body)
	for scanner.Scan() && scanner.Text() != "event: connected" {
	}
	b.Publish(&domain.StreamEvent{ID: 7, Topic: domain.RevocationTopic, Event: "access.revoked", Payload: map[string]any{"scope": "staff", "id": flowStaffID}})
	for scanner.Scan() {
	}
	if ctx.Err() != nil {
		t.Fatal("revoked stream stayed open until the test deadline")
	}
}
