package middleware

import (
	"log"
	"net/http"
	"time"
)

// RequestLogger logs non-health HTTP requests along with elapsed execution duration.
func RequestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := &statusResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		next.ServeHTTP(ww, r)

		if r.URL.Path != "/health" || ww.statusCode >= 400 {
			log.Printf("[http] %s %s %d (%v) - %s", r.Method, r.URL.Path, ww.statusCode, time.Since(start), r.RemoteAddr)
		}
	})
}

type statusResponseWriter struct {
	http.ResponseWriter
	statusCode int
}

// Unwrap lets ResponseController reach the actual connection through middleware.
func (w *statusResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusResponseWriter) FlushError() error {
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *statusResponseWriter) WriteHeader(code int) {
	w.statusCode = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusResponseWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}
