package middleware

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/pkg/response"
)

const (
	// StreamTicketLifetime matches the ticket issuer. Access changes do not
	// wait for expiry: database revocation events end streams immediately.
	StreamTicketLifetime = 5 * time.Minute
	// clockSkewAllowance tolerates small clock differences between the issuer and this service.
	clockSkewAllowance = 30 * time.Second
)

// RequireStreamTicket verifies a guest grant (order tracking or menu) issued after the app checked access.
// Domain-separated signatures cannot be reused as API keys, staff grants or login cookies.
func RequireStreamTicket(secret string) func(http.Handler) http.Handler {
	return requireStreamTicket(secret, "realtime:")
}

// RequireStaffStreamTicket verifies a staff or owner grant.
func RequireStaffStreamTicket(secret string) func(http.Handler) http.Handler {
	return requireStreamTicket(secret, "staff-realtime:")
}

type ticketClaims struct {
	Channel      string `json:"channel"`
	Expiry       int64  `json:"exp"`
	Subject      string `json:"sub"`
	SessionID    string `json:"sid"`
	RestaurantID string `json:"rid"`
}

// requireStreamTicket authorizes the request only until the signed expiry and
// attaches the ticket's identity so revocations can find the stream.
func requireStreamTicket(secret, scope string) func(http.Handler) http.Handler {
	maxAge := int64((StreamTicketLifetime + clockSkewAllowance) / time.Second)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			parts := strings.Split(r.URL.Query().Get("ticket"), ".")
			if secret == "" || len(parts) != 2 {
				response.Error(w, http.StatusUnauthorized, "stream ticket required")
				return
			}
			mac := hmac.New(sha256.New, []byte(secret))
			mac.Write([]byte(scope + parts[0]))
			sig, err := base64.RawURLEncoding.DecodeString(parts[1])
			if err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
				response.Error(w, http.StatusUnauthorized, "invalid stream ticket")
				return
			}
			payload, err := base64.RawURLEncoding.DecodeString(parts[0])
			var claims ticketClaims
			now := time.Now().Unix()
			if err != nil || json.Unmarshal(payload, &claims) != nil || claims.Channel == "" ||
				claims.Channel != r.URL.Query().Get("channel") || claims.Expiry <= now || claims.Expiry > now+maxAge {
				response.Error(w, http.StatusUnauthorized, "expired or mismatched stream ticket")
				return
			}
			ctx, cancel := context.WithDeadline(r.Context(), time.Unix(claims.Expiry, 0))
			defer cancel()
			ctx = domain.WithClaims(ctx, domain.StreamClaims{
				Subject: claims.Subject, SessionID: claims.SessionID, RestaurantID: claims.RestaurantID,
			})
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}
