package middleware

import (
	"log"
	"net/http"

	"github.com/havren/thaliq-realtime/pkg/response"
)

// Recoverer catches runtime panics and returns an internal server error response cleanly.
func Recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				log.Printf("[panic recovered] %v (%s %s)", rec, r.Method, r.URL.Path)
				response.Error(w, http.StatusInternalServerError, "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}
