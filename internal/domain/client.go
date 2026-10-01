package domain

// Client defines the contract for any real-time subscriber connection.
type Client interface {
	// ID returns the unique identifier for the connection session.
	ID() string
	// Channel returns the topic name the client is subscribed to.
	Channel() string
	// Enqueue delivers raw formatted event bytes to the client's internal queue.
	Enqueue(msg []byte) bool
	// Close terminates the client session and releases allocated resources.
	Close()
	// SendChannel exposes the read-only channel where buffered events await socket writing.
	SendChannel() <-chan []byte
	// DoneChannel signals client disconnection or socket termination.
	DoneChannel() <-chan struct{}
}
