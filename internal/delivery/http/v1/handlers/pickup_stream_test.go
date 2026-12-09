package handlers

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"testing"
)

func TestPickupGrantIsBoundToThePickupProtocol(t *testing.T) {
	const secret = "test pickup secret"
	const id = "513e9df6-4f8e-43f0-9048-3add050b3812"
	const now = 1000
	grant := PickupGrant{RestaurantID: id, BranchID: id, StaffID: id, DeviceID: id,
		SessionID: id, ConnectionID: id, Expires: now + 30, Lease: now + 300, AuthVersion: 4}
	sign := func(g PickupGrant, prefix string) string {
		raw, err := json.Marshal(g)
		if err != nil {
			t.Fatal(err)
		}
		body := base64.RawURLEncoding.EncodeToString(raw)
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(prefix + body))
		return body + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	}
	ticket := sign(grant, "pickup-realtime:")
	if decoded, ok := decodePickupGrant(ticket, secret, now); !ok || decoded != grant {
		t.Fatalf("valid grant rejected: %+v", decoded)
	}
	if _, ok := decodePickupGrant(ticket, secret, now+30); ok {
		t.Fatal("expired handshake accepted")
	}
	if _, ok := decodePickupGrant(sign(grant, "staff-realtime:"), secret, now); ok {
		t.Fatal("cross-protocol grant accepted")
	}
	grant.Lease = now + 3600
	if _, ok := decodePickupGrant(sign(grant, "pickup-realtime:"), secret, now); ok {
		t.Fatal("unbounded lease accepted")
	}
}
