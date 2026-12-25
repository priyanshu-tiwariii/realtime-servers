package postgres

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestOrderPushCallbackOutcomes(t *testing.T) {
	target := orderPushTarget{RestaurantID: "restaurant", BranchID: "branch", OrderID: "order", SubscriptionID: "subscription"}
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		want      string
		wantError bool
	}{
		{"accepted", 200, `{"outcome":"accepted"}`, "sent", false},
		{"permanent", 200, `{"outcome":"permanent"}`, "discard", false},
		{"retryable", 200, `{"outcome":"retryable"}`, "retry", false},
		{"unavailable", 503, `{}`, "retry", true},
		{"unknown outcome", 200, `{}`, "retry", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var got orderPushTarget
				if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer test-secret" ||
					json.NewDecoder(r.Body).Decode(&got) != nil || got != target {
					t.Error("callback used an invalid method, credential, or target")
				}
				w.WriteHeader(tc.status)
				if _, err := w.Write([]byte(tc.body)); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			relay := &OrderPushRelay{callbackURL: server.URL, secret: "test-secret", client: server.Client()}
			got, err := relay.deliver(context.Background(), target)
			if got != tc.want || (err != nil) != tc.wantError {
				t.Fatalf("deliver = %q, %v, want %q, error=%t", got, err, tc.want, tc.wantError)
			}
		})
	}
}
