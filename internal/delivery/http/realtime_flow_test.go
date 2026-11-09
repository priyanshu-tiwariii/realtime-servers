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
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/havren/serva-realtime/internal/infrastructure/buffer"
	"github.com/havren/serva-realtime/pkg/config"
)

type testListener struct{}

func (testListener) Start()               {}
func (testListener) Stop()                {}
func (testListener) EnsureChannel(string) {}
func (testListener) IsConnected() bool    { return true }
func (testListener) LastError() string    { return "" }

func TestAuthenticatedBroadcastReachesStream(t *testing.T) {
	b := broker.NewMemoryBroker(buffer.NewRingBuffer(50))
	defer b.Close()
	listener := testListener{}
	server := httptest.NewServer(NewRouter(&RouterDeps{
		Config:        &config.Config{APISecret: "test-secret", AllowedOrigins: []string{"http://localhost"}},
		HealthUseCase: usecase.NewHealthUseCase(b, listener), StreamUseCase: usecase.NewStreamUseCase(b, listener),
		BroadcastUseCase: usecase.NewBroadcastUseCase(b),
	}))
	defer server.Close()
	channel := "branch:11111111-1111-4111-8111-111111111111:kitchen"
	raw := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"channel":%q,"exp":%d}`, channel, time.Now().Unix()+120)))
	mac := hmac.New(sha256.New, []byte("test-secret"))
	mac.Write([]byte("realtime:" + raw))
	token := raw + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/stream?channel="+channel+"&ticket="+token, nil)
	stream, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	if stream.StatusCode != 200 {
		t.Fatalf("stream status %d", stream.StatusCode)
	}
	request, _ = http.NewRequestWithContext(ctx, "POST", server.URL+"/api/v1/broadcast", strings.NewReader(fmt.Sprintf(`{"topic":%q,"event":"order.created","payload":{"orderId":"test-order"}}`, channel)))
	request.Header.Set("Authorization", "Bearer test-secret")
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
