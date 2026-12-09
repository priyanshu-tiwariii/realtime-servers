package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCORSAllowlistEnforcement(t *testing.T) {
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	restricted := CORS([]string{"https://pos.example.com", "https://staging.example.com"})(okHandler)

	t.Run("allows configured origin with Vary header", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/stream", nil)
		req.Header.Set("Origin", "https://pos.example.com")
		res := httptest.NewRecorder()
		restricted.ServeHTTP(res, req)
		if res.Header().Get("Access-Control-Allow-Origin") != "https://pos.example.com" {
			t.Fatalf("unexpected ACAO: %q", res.Header().Get("Access-Control-Allow-Origin"))
		}
		if res.Header().Get("Vary") != "Origin" {
			t.Fatalf("missing Vary: Origin header: %q", res.Header().Get("Vary"))
		}
	})

	t.Run("does not emit ACAO for untrusted origin", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/stream", nil)
		req.Header.Set("Origin", "https://evil.example.com")
		res := httptest.NewRecorder()
		restricted.ServeHTTP(res, req)
		if got := res.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("untrusted origin received ACAO: %q", got)
		}
	})

	t.Run("blocks preflight from untrusted origin", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "/stream", nil)
		req.Header.Set("Origin", "https://evil.example.com")
		res := httptest.NewRecorder()
		restricted.ServeHTTP(res, req)
		if res.Code != http.StatusForbidden {
			t.Fatalf("status %d, want 403", res.Code)
		}
		if got := res.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("untrusted preflight received ACAO: %q", got)
		}
	})

	t.Run("allows wildcard configuration", func(t *testing.T) {
		wildcard := CORS([]string{"*"})(okHandler)
		req := httptest.NewRequest(http.MethodOptions, "/stream", nil)
		req.Header.Set("Origin", "https://any.example.com")
		res := httptest.NewRecorder()
		wildcard.ServeHTTP(res, req)
		if res.Code != http.StatusNoContent {
			t.Fatalf("status %d, want 204", res.Code)
		}
		if got := res.Header().Get("Access-Control-Allow-Origin"); got != "https://any.example.com" {
			t.Fatalf("unexpected wildcard ACAO: %q", got)
		}
	})
}
