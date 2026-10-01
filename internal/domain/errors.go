package domain

import "errors"

var (
	// ErrUnauthorized is returned when an API key or auth token is invalid or missing.
	ErrUnauthorized = errors.New("unauthorized: missing or invalid credentials")
	// ErrTopicRequired is returned when a broadcast request omits the topic.
	ErrTopicRequired = errors.New("topic is required")
	// ErrStreamingUnsupported indicates the HTTP ResponseWriter cannot flush streams.
	ErrStreamingUnsupported = errors.New("HTTP response streaming is not supported by runtime")
)
