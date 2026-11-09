package middleware

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/havren/serva-realtime/pkg/response"
)

// RequireStreamTicket verifies a short-lived grant issued after the app checks live tenant access.
// Domain-separated signatures cannot be reused as API keys or staff login cookies.
func RequireStreamTicket(secret string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			parts := strings.Split(r.URL.Query().Get("ticket"), ".")
			if secret == "" || len(parts) != 2 {
				response.Error(w, http.StatusUnauthorized, "stream ticket required")
				return
			}
			mac := hmac.New(sha256.New, []byte(secret))
			mac.Write([]byte("realtime:" + parts[0]))
			sig, err := base64.RawURLEncoding.DecodeString(parts[1])
			if err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
				response.Error(w, http.StatusUnauthorized, "invalid stream ticket")
				return
			}
			payload, err := base64.RawURLEncoding.DecodeString(parts[0])
			var claims struct {
				Channel string `json:"channel"`
				Expiry  int64  `json:"exp"`
			}
			now := time.Now().Unix()
			if err != nil || json.Unmarshal(payload, &claims) != nil || claims.Channel != r.URL.Query().Get("channel") || claims.Expiry <= now || claims.Expiry > now+300 {
				response.Error(w, http.StatusUnauthorized, "expired or mismatched stream ticket")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
