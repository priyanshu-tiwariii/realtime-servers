package domain

import (
	"context"
	"strings"
)

// RevocationTopic carries database access changes. It is never fanned out to clients.
const RevocationTopic = "_control:revoke"

// StreamClaims identify who a stream belongs to so an access change can end it.
type StreamClaims struct {
	// Subject is "staff:<id>" or "user:<id>"; empty for guest streams.
	Subject string
	// SessionID is the staff portal session that obtained the ticket.
	SessionID string
	// RestaurantID scopes tenant-wide revocations.
	RestaurantID string
}

// ClaimedClient is implemented by connections that carry verified ticket claims.
type ClaimedClient interface {
	Claims() StreamClaims
}

// Revocation is an access change emitted by the database.
type Revocation struct {
	Scope string
	ID    string
}

// RevocationFromPayload decodes the database control payload.
func RevocationFromPayload(payload any) (Revocation, bool) {
	fields, ok := payload.(map[string]any)
	if !ok {
		return Revocation{}, false
	}
	scope, _ := fields["scope"].(string)
	id, _ := fields["id"].(string)
	if scope == "" || id == "" {
		return Revocation{}, false
	}
	return Revocation{Scope: scope, ID: strings.ToLower(id)}, true
}

// Matches reports whether the revocation applies to a stream on channel with claims.
func (r Revocation) Matches(channel string, claims StreamClaims) bool {
	channel = strings.ToLower(channel)
	switch r.Scope {
	case "staff":
		return strings.EqualFold(claims.Subject, "staff:"+r.ID)
	case "user":
		return strings.EqualFold(claims.Subject, "user:"+r.ID)
	case "staff_session":
		return strings.EqualFold(claims.SessionID, r.ID)
	case "branch":
		return strings.HasPrefix(channel, "branch:"+r.ID+":")
	case "restaurant":
		return strings.EqualFold(claims.RestaurantID, r.ID) || strings.HasPrefix(channel, "restaurant:"+r.ID+":") ||
			channel == "menu:"+r.ID
	default:
		return false
	}
}

type claimsKey struct{}

// WithClaims stores verified ticket claims on a request context.
func WithClaims(ctx context.Context, claims StreamClaims) context.Context {
	return context.WithValue(ctx, claimsKey{}, claims)
}

// ClaimsFromContext returns verified ticket claims, if any.
func ClaimsFromContext(ctx context.Context) StreamClaims {
	claims, _ := ctx.Value(claimsKey{}).(StreamClaims)
	return claims
}
