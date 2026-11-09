package middleware

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func ticket(channel, secret string, exp int64) string {
	payload := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"channel":%q,"exp":%d}`, channel, exp)))
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("realtime:" + payload))
	return payload + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestStreamTicketScope(t *testing.T) {
	channel := "branch:11111111-1111-4111-8111-111111111111:kitchen"
	now := time.Now().Unix()
	for _, tc := range []struct {
		name, token, secret string
		status              int
	}{
		{"valid", ticket(channel, "secret", now+120), "secret", 204},
		{"missing", "", "secret", 401},
		{"tampered", ticket(channel, "other", now+120), "secret", 401},
		{"wrong channel", ticket(channel+"-other", "secret", now+120), "secret", 401},
		{"expired", ticket(channel, "secret", now-1), "secret", 401},
		{"unbounded lifetime", ticket(channel, "secret", now+3600), "secret", 401},
		{"missing server secret", ticket(channel, "secret", now+120), "", 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := RequireStreamTicket(tc.secret)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
			req := httptest.NewRequest("GET", "/stream?channel="+channel+"&ticket="+tc.token, nil)
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if res.Code != tc.status {
				t.Fatalf("status %d, want %d", res.Code, tc.status)
			}
		})
	}
}
