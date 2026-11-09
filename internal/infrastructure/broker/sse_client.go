package broker

import (
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"

	"github.com/havren/serva-realtime/internal/domain"
)

const defaultClientBufferSize = 256

// SSEClient implements domain.Client for HTTP Server-Sent Events subscribers.
type SSEClient struct {
	id        string
	channel   string
	send      chan []byte
	done      chan struct{}
	ip        string
	createdAt time.Time
	closeOnce sync.Once
}

var _ domain.Client = (*SSEClient)(nil)

// NewSSEClient initializes a thread-safe client connection.
func NewSSEClient(channel, ip string) *SSEClient {
	return &SSEClient{
		id:        generateClientID(),
		channel:   channel,
		send:      make(chan []byte, defaultClientBufferSize),
		done:      make(chan struct{}),
		ip:        ip,
		createdAt: time.Now(),
	}
}

func (c *SSEClient) ID() string {
	return c.id
}

func (c *SSEClient) Channel() string {
	return c.channel
}

func (c *SSEClient) Enqueue(msg []byte) bool {
	select {
	case <-c.done:
		return false
	case c.send <- msg:
		return true
	default:
		// Reconnect and replay rather than silently losing a slow client's updates.
		c.Close()
		return false
	}
}

func (c *SSEClient) Close() {
	c.closeOnce.Do(func() {
		close(c.done)
	})
}

func (c *SSEClient) SendChannel() <-chan []byte {
	return c.send
}

func (c *SSEClient) DoneChannel() <-chan struct{} {
	return c.done
}

func generateClientID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return time.Now().Format("20060102150405.000000")
	}
	return hex.EncodeToString(b)
}
