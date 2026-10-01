package middleware

import (
	"net/http"
	"strings"

	"github.com/havren/thaliq-realtime/pkg/response"
)

// RequireAPIKey protects administrative and internal endpoints against unauthorized access.
func RequireAPIKey(apiSecret string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if apiSecret == "" {
				// Permissive mode in local development if secret unset
				next.ServeHTTP(w, r)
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

			if token != apiSecret {
				response.Error(w, http.StatusUnauthorized, "unauthorized")
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
