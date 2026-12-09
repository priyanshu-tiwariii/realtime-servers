package ports

// PushJob represents an individual web push notification delivery task.
type PushJob struct {
	Endpoint        string `json:"endpoint"`
	P256dh          string `json:"p256dh"`
	Auth            string `json:"auth"`
	Payload         string `json:"payload"`
	VAPIDPublicKey  string `json:"vapid_public_key,omitempty"`
	VAPIDPrivateKey string `json:"vapid_private_key,omitempty"`
	VAPIDSubject    string `json:"vapid_subject,omitempty"`
}

// PushStats encapsulates real-time worker pool metrics.
type PushStats struct {
	ActiveWorkers  int   `json:"active_workers"`
	QueueLength    int   `json:"queue_length"`
	TotalDelivered int64 `json:"total_delivered"`
	TotalFailed    int64 `json:"total_failed"`
}

// PushDispatcher defines the port for non-blocking asynchronous push dispatching.
type PushDispatcher interface {
	// Enqueue submits a push job to the worker pool. Returns false if the queue is saturated.
	Enqueue(job PushJob) bool
	// Stats reports worker pool health and throughput.
	Stats() PushStats
	// Close drains and halts worker goroutines cleanly.
	Close()
}
