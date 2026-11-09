package validator

import (
	"errors"
	"regexp"
	"strings"
)

var (
	staffChannelRegex    = regexp.MustCompile(`^branch:([0-9a-fA-F-]{36}):(kitchen|waiter|cashier)$`)
	customerChannelRegex = regexp.MustCompile(`^session:([a-zA-Z0-9_-]{10,64})$`)

	// ErrInvalidChannelFormat is returned when a channel name fails validation rules.
	ErrInvalidChannelFormat = errors.New("invalid channel format: must match branch or session pattern")
	// ErrEmptyChannel is returned when no channel query parameter is supplied.
	ErrEmptyChannel = errors.New("channel parameter is required")
)

// ValidateChannel ensures the channel strictly conforms to domain routing specifications.
func ValidateChannel(channel string) error {
	trimmed := strings.TrimSpace(channel)
	if trimmed == "" {
		return ErrEmptyChannel
	}

	if staffChannelRegex.MatchString(trimmed) || customerChannelRegex.MatchString(trimmed) {
		return nil
	}

	return ErrInvalidChannelFormat
}
