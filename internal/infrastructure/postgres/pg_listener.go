package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	internalWakeChannel = "_internal_pg_sync"
	maxBackoff          = 30 * time.Second
)

// PostgresListener implements ports.DatabaseEventListener via pgconn.
type PostgresListener struct {
	dbURL      string
	broker     ports.EventBroker
	subMu      sync.RWMutex
	channels   map[string]bool
	subQueue   chan string
	ctx        context.Context
	cancel     context.CancelFunc
	connected  bool
	connMu     sync.RWMutex
	lastErr    error
	lastErrMu  sync.RWMutex
}

var _ ports.DatabaseEventListener = (*PostgresListener)(nil)

// NewPostgresListener initializes the PostgreSQL LISTEN/NOTIFY adapter.
func NewPostgresListener(dbURL string, broker ports.EventBroker) *PostgresListener {
	ctx, cancel := context.WithCancel(context.Background())
	return &PostgresListener{
		dbURL:    dbURL,
		broker:   broker,
		channels: make(map[string]bool),
		subQueue: make(chan string, 1024),
		ctx:      ctx,
		cancel:   cancel,
	}
}

func (l *PostgresListener) Start() {
	if l.dbURL == "" {
		log.Println("[pg-listener] Warning: DATABASE_URL not set. Running in standalone memory mode.")
		return
	}
	go l.run()
}

func (l *PostgresListener) EnsureChannel(channel string) {
	if l.dbURL == "" || channel == "" {
		return
	}

	l.subMu.RLock()
	alreadyListening := l.channels[channel]
	l.subMu.RUnlock()

	if alreadyListening {
		return
	}

	l.subMu.Lock()
	l.channels[channel] = true
	l.subMu.Unlock()

	select {
	case l.subQueue <- channel:
	default:
	}
}

func (l *PostgresListener) IsConnected() bool {
	l.connMu.RLock()
	defer l.connMu.RUnlock()
	return l.connected
}

func (l *PostgresListener) LastError() string {
	l.lastErrMu.RLock()
	defer l.lastErrMu.RUnlock()
	if l.lastErr != nil {
		return l.lastErr.Error()
	}
	return ""
}

func (l *PostgresListener) setConnected(c bool, err error) {
	l.connMu.Lock()
	l.connected = c
	l.connMu.Unlock()

	l.lastErrMu.Lock()
	l.lastErr = err
	l.lastErrMu.Unlock()
}

func (l *PostgresListener) run() {
	backoff := 1 * time.Second

	for {
		select {
		case <-l.ctx.Done():
			log.Println("[pg-listener] Terminating listener loop.")
			return
		default:
		}

		log.Println("[pg-listener] Connecting to PostgreSQL...")
		conn, err := pgx.Connect(l.ctx, l.dbURL)
		if err != nil {
			l.setConnected(false, err)
			log.Printf("[pg-listener] Connection failed: %v. Retrying in %v...", err, backoff)
			time.Sleep(backoff)
			backoff = minDuration(backoff*2, maxBackoff)
			continue
		}

		log.Println("[pg-listener] Connected to PostgreSQL. Registering LISTEN subscriptions...")
		l.setConnected(true, nil)
		backoff = 1 * time.Second

		if err := l.subscribeAll(conn); err != nil {
			log.Printf("[pg-listener] Subscription error: %v", err)
			_ = conn.Close(context.Background())
			continue
		}

		l.listenLoop(conn)
		_ = conn.Close(context.Background())
		l.setConnected(false, fmt.Errorf("connection closed"))
	}
}

func (l *PostgresListener) subscribeAll(conn *pgx.Conn) error {
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()

	_, err := conn.Exec(ctx, fmt.Sprintf("LISTEN %s;", internalWakeChannel))
	if err != nil {
		return err
	}

	l.subMu.RLock()
	toSub := make([]string, 0, len(l.channels))
	for ch := range l.channels {
		toSub = append(toSub, ch)
	}
	l.subMu.RUnlock()

	for _, ch := range toSub {
		cmd := fmt.Sprintf("LISTEN %s;", sanitizeIdentifier(ch))
		if _, err := conn.Exec(ctx, cmd); err != nil {
			log.Printf("[pg-listener] Failed to LISTEN on %s: %v", ch, err)
		} else {
			log.Printf("[pg-listener] Actively listening on Postgres channel: %s", ch)
		}
	}

	return nil
}

func (l *PostgresListener) listenLoop(conn *pgx.Conn) {
	for {
		select {
		case <-l.ctx.Done():
			return
		default:
		}

		l.drainSubQueue(conn)

		waitCtx, cancel := context.WithTimeout(l.ctx, 30*time.Second)
		notification, err := conn.WaitForNotification(waitCtx)
		cancel()

		if err != nil {
			if l.ctx.Err() != nil {
				return
			}
			if errors.Is(err, context.DeadlineExceeded) || pgconn.Timeout(err) {
				continue
			}
			log.Printf("[pg-listener] Connection error: %v", err)
			return
		}

		if notification == nil || notification.Channel == internalWakeChannel {
			continue
		}

		l.handleNotification(notification)
	}
}

func (l *PostgresListener) drainSubQueue(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()

	for {
		select {
		case ch := <-l.subQueue:
			cmd := fmt.Sprintf("LISTEN %s;", sanitizeIdentifier(ch))
			if _, err := conn.Exec(ctx, cmd); err != nil {
				log.Printf("[pg-listener] Failed to dynamically attach %s: %v", ch, err)
			} else {
				log.Printf("[pg-listener] Attached LISTEN to channel: %s", ch)
			}
		default:
			return
		}
	}
}

func (l *PostgresListener) handleNotification(n *pgconn.Notification) {
	topic := n.Channel
	raw := n.Payload

	var payloadMap map[string]any
	if err := json.Unmarshal([]byte(raw), &payloadMap); err != nil {
		payloadMap = map[string]any{"raw": raw}
	}

	eventName := "message"
	if ev, ok := payloadMap["event"].(string); ok && ev != "" {
		eventName = ev
	}

	event := domain.NewStreamEvent(topic, eventName, payloadMap)
	delivered := l.broker.Publish(event)

	log.Printf("[pg-listener] NOTIFY received on %s (%s) -> delivered to %d subscribers", topic, eventName, delivered)
}

func (l *PostgresListener) Stop() {
	l.cancel()
}

func sanitizeIdentifier(s string) string {
	return `"` + s + `"`
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
