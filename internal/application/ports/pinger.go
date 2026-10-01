package ports

// KeepAlivePinger defines the contract for running periodic keep-alive requests.
type KeepAlivePinger interface {
	// Start starts the keepalive background worker.
	Start()
	// Stop halts the keepalive worker cleanly.
	Stop()
}
