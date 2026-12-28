package validator

import "testing"

func TestBookingChannels(t *testing.T) {
	const id = "11111111-1111-4111-8111-111111111111"
	cases := []struct {
		channel string
		staff   bool
	}{
		{"branch:" + id + ":bookings", true},
		{"restaurant:" + id + ":bookings", true},
		{"branch:" + id + ":waiter", true},
		{"restaurant:" + id + ":orders", true},
		{"restaurant:" + id + ":waiter", false},
		{"branch:" + id + ":bookings:extra", false},
		{"branch:not-an-id:bookings", false},
		{"session:" + id, false},
	}
	for _, tc := range cases {
		t.Run(tc.channel, func(t *testing.T) {
			if got := IsStaffChannel(tc.channel); got != tc.staff {
				t.Fatalf("IsStaffChannel = %v, want %v", got, tc.staff)
			}
		})
	}
}
