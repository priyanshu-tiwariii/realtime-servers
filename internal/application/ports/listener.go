package ports

// DatabaseEventListener defines the contract for capturing external database notification events.
type DatabaseEventListener interface {
	// Start begins listening to the persistent database connection loop.
	Start()
	// EnsureChannel ensures that the database is actively forwarding events for the specified channel.
	EnsureChannel(channel string)
	// IsConnected returns the current connection health to the database.
	IsConnected() bool
	// LastError returns the error string from the last failure, if any.
	LastError() string
	// Stop gracefully terminates the listener connection.
	Stop()
}
