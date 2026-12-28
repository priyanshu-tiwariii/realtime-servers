package validator

import (
	"errors"
	"regexp"
	"strings"
)

const uuidPattern = `[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`

var (
	staffChannelRegex      = regexp.MustCompile(`^branch:` + uuidPattern + `:(kitchen|waiter|cashier|bookings)$`)
	restaurantChannelRegex = regexp.MustCompile(`^restaurant:` + uuidPattern + `:(orders|configuration|bookings)$`)
	customerChannelRegex   = regexp.MustCompile(`^session:` + uuidPattern + `$`)
	menuChannelRegex       = regexp.MustCompile(`^menu:` + uuidPattern + `$`)

	// ErrInvalidChannelFormat is returned when a channel name fails validation rules.
	ErrInvalidChannelFormat = errors.New("invalid channel format: must match branch, restaurant, session or menu pattern")
	// ErrEmptyChannel is returned when no channel query parameter is supplied.
	ErrEmptyChannel = errors.New("channel parameter is required")
)

// ValidateChannel ensures the channel strictly conforms to domain routing specifications.
func ValidateChannel(channel string) error {
	trimmed := strings.TrimSpace(channel)
	if trimmed == "" {
		return ErrEmptyChannel
	}
	if IsStaffChannel(trimmed) || IsGuestChannel(trimmed) {
		return nil
	}
	return ErrInvalidChannelFormat
}

// IsStaffChannel reports whether a channel requires a staff or owner grant.
func IsStaffChannel(channel string) bool {
	return staffChannelRegex.MatchString(channel) || restaurantChannelRegex.MatchString(channel)
}

// IsGuestChannel reports whether a channel serves guests: order tracking or a public menu.
func IsGuestChannel(channel string) bool {
	return customerChannelRegex.MatchString(channel) || menuChannelRegex.MatchString(channel)
}
