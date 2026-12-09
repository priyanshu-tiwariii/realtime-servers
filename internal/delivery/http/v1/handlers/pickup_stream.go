package handlers

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
)

type PickupGrant struct {
	RestaurantID string `json:"restaurantId"`
	BranchID     string `json:"branchId"`
	StaffID      string `json:"staffId"`
	DeviceID     string `json:"deviceId"`
	SessionID    string `json:"sessionId"`
	ConnectionID string `json:"connectionId"`
	Expires      int64  `json:"exp"`
	Lease        int64  `json:"leaseExp"`
	AuthVersion  int64  `json:"authVersion"`
}

type PickupAccess interface {
	Allowed(PickupGrant) bool
	SetLease(context.Context, PickupGrant, *time.Time, bool) bool
}

type PickupStream struct {
	Access PickupAccess
	Branch *usecase.StreamUseCase
	Broker ports.EventBroker
	Secret string
}

var pickupUUID = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

func decodePickupGrant(ticket, secret string, now int64) (PickupGrant, bool) {
	var grant PickupGrant
	body, signature, ok := strings.Cut(ticket, ".")
	if !ok || secret == "" || len(ticket) > 2048 {
		return grant, false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("pickup-realtime:" + body))
	sig, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil || !hmac.Equal(mac.Sum(nil), sig) {
		return grant, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil || json.Unmarshal(raw, &grant) != nil ||
		grant.Expires <= now || grant.Expires > now+35 || grant.Lease < grant.Expires || grant.Lease > now+305 || grant.AuthVersion < 0 {
		return grant, false
	}
	for _, id := range []string{grant.RestaurantID, grant.BranchID, grant.StaffID, grant.DeviceID, grant.SessionID, grant.ConnectionID} {
		if !pickupUUID.MatchString(id) {
			return grant, false
		}
	}
	return grant, true
}

func PickupDeviceTopic(branchID, staffID, deviceID string) string {
	return "pickup-device:" + branchID + ":" + staffID + ":" + deviceID
}

func PublishPickup(ctx context.Context, events ports.EventBroker, topic, event string, payload any) error {
	value := domain.NewStreamEvent(topic, event, payload)
	if shared, ok := events.(ports.ReliablePublisher); ok {
		_, err := shared.PublishEvent(ctx, value)
		return err
	}
	events.Publish(value)
	return nil
}

func (h *PickupStream) Renew(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Ticket string `json:"ticket"`
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&input) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	grant, ok := decodePickupGrant(input.Ticket, h.Secret, time.Now().Unix())
	if !ok || !h.Access.Allowed(grant) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	until := time.Unix(grant.Lease, 0)
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if !h.Access.SetLease(ctx, grant, &until, true) {
		w.WriteHeader(http.StatusConflict)
		return
	}
	if err := PublishPickup(ctx, h.Broker, PickupDeviceTopic(grant.BranchID, grant.StaffID, grant.DeviceID),
		"pickup.renew", map[string]any{"connectionId": grant.ConnectionID, "leaseExp": grant.Lease}); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *PickupStream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	grant, ok := decodePickupGrant(r.URL.Query().Get("ticket"), h.Secret, time.Now().Unix())
	if !ok {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if !h.Access.Allowed(grant) || !h.Branch.IsReady() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	ctx := r.Context()
	controller := http.NewResponseController(w)
	if controller.SetWriteDeadline(time.Now().Add(4*time.Second)) != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	defer controller.SetWriteDeadline(time.Time{})
	private := broker.NewSSEClient(PickupDeviceTopic(grant.BranchID, grant.StaffID, grant.DeviceID), r.RemoteAddr)
	h.Broker.Register(private)
	defer h.Broker.Unregister(private)
	branch := broker.NewSSEClient("branch:"+grant.BranchID+":waiter", r.RemoteAddr)
	h.Branch.Subscribe(branch)
	defer h.Branch.Unsubscribe(branch)
	until := time.Unix(grant.Lease, 0)
	leaseCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	set := h.Access.SetLease(leaseCtx, grant, &until, false)
	cancel()
	if !set {
		w.WriteHeader(http.StatusConflict)
		return
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		h.Access.SetLease(cleanup, grant, nil, false)
	}()
	write := func(frame []byte) bool {
		if !time.Now().Before(until) || !h.Access.Allowed(grant) || !h.Branch.IsReady() {
			return false
		}
		if controller.SetWriteDeadline(time.Now().Add(4*time.Second)) != nil {
			return false
		}
		defer controller.SetWriteDeadline(time.Time{})
		_, err := w.Write(frame)
		return err == nil && controller.Flush() == nil
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "private, no-store, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	if !write([]byte("event: connected\ndata: {}\n\n")) {
		return
	}
	ping := time.NewTicker(7 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-private.DoneChannel():
			return
		case <-branch.DoneChannel():
			return
		case <-ping.C:
			if !write([]byte("event: heartbeat\ndata: {}\n\n")) {
				return
			}
		case frame := <-branch.SendChannel():
			if !write(frame) {
				return
			}
		case frame := <-private.SendChannel():
			_, data, _ := bytes.Cut(frame, []byte("\ndata: "))
			if bytes.Contains(frame, []byte("\nevent: pickup.renew\n")) {
				var renewal struct {
					Connection string `json:"connectionId"`
					Lease      int64  `json:"leaseExp"`
				}
				if json.Unmarshal(bytes.TrimSpace(data), &renewal) == nil && renewal.Connection == grant.ConnectionID {
					next := time.Unix(renewal.Lease, 0)
					if time.Now().Before(until) && next.After(until) {
						until = next
					}
				}
				continue
			}
			var offer struct {
				Connection string `json:"connectionId"`
			}
			if json.Unmarshal(bytes.TrimSpace(data), &offer) != nil || offer.Connection != grant.ConnectionID {
				continue
			}
			if !write(frame) {
				return
			}
		}
	}
}
