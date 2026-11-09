package middleware

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/havren/serva-realtime/pkg/response"
)

// RequireAPIKey protects administrative and internal endpoints against unauthorized access.
func RequireAPIKey(apiSecret string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if apiSecret == "" {
				response.Error(w, http.StatusServiceUnavailable, "API secret not configured")
				return
			}

			authHeader := r.Header.Get("Authorization")
			token := strings.TrimPrefix(authHeader, "Bearer ")
			if token == "" {
				token = r.Header.Get("X-API-Key")
			}
			if token == "" {
				token = r.URL.Query().Get("token")
			}
			if token == "" {
				token = r.URL.Query().Get("api_key")
			}

			if subtle.ConstantTimeCompare([]byte(token), []byte(apiSecret)) != 1 {
				response.Error(w, http.StatusUnauthorized, "unauthorized")
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
