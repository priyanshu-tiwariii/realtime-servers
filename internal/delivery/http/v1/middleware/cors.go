package middleware

import "net/http"

// CORS returns a middleware configuring Cross-Origin Resource Sharing.
func CORS(allowedOrigins []string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			allowOrigin := "*"

			if len(allowedOrigins) > 0 && allowedOrigins[0] != "*" {
				if origin != "" {
					for _, o := range allowedOrigins {
						if o == origin || o == "*" {
							allowOrigin = origin
							break
						}
					}
				} else {
					allowOrigin = allowedOrigins[0]
				}
			} else if origin != "" {
				allowOrigin = origin
			}

			w.Header().Set("Access-Control-Allow-Origin", allowOrigin)
			w.Header().Set("Access-Control-Allow-Credentials", "true")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key, X-Requested-With, Cache-Control, Last-Event-ID")
			w.Header().Set("Access-Control-Expose-Headers", "Last-Event-ID")

			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
