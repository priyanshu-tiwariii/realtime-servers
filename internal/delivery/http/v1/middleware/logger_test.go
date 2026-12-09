package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type deadlineWriter struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (w *deadlineWriter) SetWriteDeadline(value time.Time) error { w.deadline = value; return nil }
func TestResponseControllerTraversesLogger(t *testing.T) {
	original := &deadlineWriter{ResponseRecorder: httptest.NewRecorder()}
	wrapped := &statusResponseWriter{ResponseWriter: original}
	deadline := time.Now().Add(time.Second)
	if err := http.NewResponseController(wrapped).SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if !original.deadline.Equal(deadline) {
		t.Fatal("deadline never reached underlying response")
	}
	if err := http.NewResponseController(wrapped).Flush(); err != nil {
		t.Fatal(err)
	}
}
