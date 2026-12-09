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
	maxBackoff = 30 * time.Second
)

// PostgresListener implements ports.DatabaseEventListener via pgconn.
type PostgresListener struct {
	dbURL      string
	broker     ports.EventBroker
	ctx        context.Context
	cancel     context.CancelFunc
	connected  bool
	standingBy bool
	connMu     sync.RWMutex
	lastErr   error
	lastErrMu sync.RWMutex
	// LeaderKey enables session-scoped advisory leader election for shared delivery.
	LeaderKey int64
	wg        sync.WaitGroup
	startOnce sync.Once
}

var _ ports.DatabaseEventListener = (*PostgresListener)(nil)

// NewPostgresListener initializes the PostgreSQL LISTEN/NOTIFY adapter.
func NewPostgresListener(dbURL string, broker ports.EventBroker) *PostgresListener {
	ctx, cancel := context.WithCancel(context.Background())
	return &PostgresListener{
		dbURL:  dbURL,
		broker: broker,
		ctx:    ctx,
		cancel: cancel,
	}
}

func (l *PostgresListener) Start() {
	if l.dbURL == "" {
		log.Println("[pg-listener] Warning: DATABASE_URL not set. Running in standalone memory mode.")
		return
	}
	l.startOnce.Do(func() { l.wg.Add(1); go func() { defer l.wg.Done(); l.run() }() })
}

func (l *PostgresListener) EnsureChannel(channel string) {
	// All scoped envelopes arrive on one permanent subscription. No per-customer
	// LISTEN statements, growing channel registry or attachment race is necessary.
}

func (l *PostgresListener) IsConnected() bool {
	l.connMu.RLock()
	defer l.connMu.RUnlock()
	return l.connected
}

// IsStandingBy reports whether the database is reachable while another replica holds the leader lock.
func (l *PostgresListener) IsStandingBy() bool {
	l.connMu.RLock()
	defer l.connMu.RUnlock()
	return l.standingBy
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
	l.setState(c, false, err)
}

func (l *PostgresListener) setState(connected, standingBy bool, err error) {
	l.connMu.Lock()
	l.connected = connected
	l.standingBy = standingBy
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
		connectCtx, connectCancel := context.WithTimeout(l.ctx, 5*time.Second)
		conn, err := pgx.Connect(connectCtx, l.dbURL)
		connectCancel()
		if err != nil {
			l.setConnected(false, err)
			log.Printf("[pg-listener] Connection failed: %v. Retrying in %v...", err, backoff)
			select {
			case <-l.ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = minDuration(backoff*2, maxBackoff)
			continue
		}

		if l.LeaderKey != 0 {
			var leader bool
			leaseCtx, leaseCancel := context.WithTimeout(l.ctx, 5*time.Second)
			err = conn.QueryRow(leaseCtx, "SELECT pg_try_advisory_lock($1)", l.LeaderKey).Scan(&leader)
			leaseCancel()
			if err != nil || !leader {
				_ = conn.Close(context.Background())
				l.setState(false, err == nil, err)
				select {
				case <-l.ctx.Done():
					return
				case <-time.After(time.Second):
				}
				continue
			}
		}
		log.Println("[pg-listener] Connected to PostgreSQL. Registering LISTEN subscriptions...")
		backoff = 1 * time.Second

		if err := l.subscribeAll(conn); err != nil {
			l.setConnected(false, err)
			log.Printf("[pg-listener] Subscription error: %v", err)
			_ = conn.Close(context.Background())
			select {
			case <-l.ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = minDuration(backoff*2, maxBackoff)
			continue
		}
		l.setConnected(true, nil)
		if broker, ok := l.broker.(interface{ BroadcastResync() }); ok {
			broker.BroadcastResync()
		} else {
			for channel := range l.broker.Stats().ChannelBreakdown {
				l.broker.Publish(domain.NewStreamEvent(channel, "resync", map[string]any{}))
			}
		}

		l.listenLoop(conn)
		_ = conn.Close(context.Background())
		l.setConnected(false, fmt.Errorf("connection closed"))
	}
}

func (l *PostgresListener) subscribeAll(conn *pgx.Conn) error {
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()

	_, err := conn.Exec(ctx, "LISTEN serva_events;")
	if err != nil {
		return err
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

		waitCtx, cancel := context.WithTimeout(l.ctx, 30*time.Second)
		notification, err := conn.WaitForNotification(waitCtx)
		cancel()

		if err != nil {
			if l.ctx.Err() != nil {
				return
			}
			if errors.Is(err, context.DeadlineExceeded) || pgconn.Timeout(err) {
				// Keep NAT/pooler idle timers fresh and detect half-open TCP drops promptly.
				pingCtx, pingCancel := context.WithTimeout(l.ctx, 5*time.Second)
				pingErr := conn.Ping(pingCtx)
				pingCancel()
				if pingErr != nil {
					if l.ctx.Err() != nil {
						return
					}
					log.Printf("[pg-listener] Keepalive ping failed: %v", pingErr)
					return
				}
				continue
			}
			log.Printf("[pg-listener] Connection error: %v", err)
			return
		}

		if notification == nil {
			continue
		}

		l.handleNotification(notification)
	}
}

func (l *PostgresListener) handleNotification(n *pgconn.Notification) {
	topic := n.Channel
	raw := n.Payload

	var payloadMap map[string]any
	if err := json.Unmarshal([]byte(raw), &payloadMap); err != nil {
		payloadMap = map[string]any{"raw": raw}
	}
	if topic == "serva_events" {
		scopedTopic, ok := payloadMap["_topic"].(string)
		if !ok || scopedTopic == "" {
			return
		}
		topic = scopedTopic
		delete(payloadMap, "_topic")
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
	l.wg.Wait()
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
