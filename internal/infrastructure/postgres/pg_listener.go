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
	// NotifyChannel is written by public.notify_channel in the same transaction
	// as the durable public.realtime_events row.
	NotifyChannel = "serva_rt"
	// recentIDs bounds deduplication between reconnect catch-up and live delivery.
	recentIDs = 8192
)

// PostgresListener relays committed database events to the broker.
//
// LISTEN delivers notifications in commit order while the connection lives.
// After a reconnect it replays the gap from public.realtime_events, so no
// event is lost and no polling is needed.
type PostgresListener struct {
	dbURL      string
	broker     ports.EventBroker
	store      ports.EventStore
	ctx        context.Context
	cancel     context.CancelFunc
	connected  bool
	standingBy bool
	connMu     sync.RWMutex
	lastErr    error
	lastErrMu  sync.RWMutex
	// LeaderKey enables session-scoped advisory leader election for shared delivery.
	LeaderKey int64
	wg        sync.WaitGroup
	startOnce sync.Once

	// Owned by the run goroutine.
	lastID int64
	seen   *idSet
}

var _ ports.DatabaseEventListener = (*PostgresListener)(nil)

// NewPostgresListener initializes the LISTEN adapter. Without a store the
// listener cannot catch up after a reconnect and asks clients to reconcile.
func NewPostgresListener(dbURL string, broker ports.EventBroker, store ports.EventStore) *PostgresListener {
	ctx, cancel := context.WithCancel(context.Background())
	return &PostgresListener{
		dbURL:  dbURL,
		broker: broker,
		store:  store,
		ctx:    ctx,
		cancel: cancel,
		seen:   newIDSet(recentIDs),
	}
}

func (l *PostgresListener) Start() {
	if l.dbURL == "" {
		log.Println("[pg-listener] Warning: DATABASE_URL not set. Running in standalone memory mode.")
		return
	}
	l.startOnce.Do(func() { l.wg.Add(1); go func() { defer l.wg.Done(); l.run() }() })
}

// EnsureChannel is a no-op: every topic arrives on one permanent subscription.
func (l *PostgresListener) EnsureChannel(string) {}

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
	backoff := time.Second
	for l.ctx.Err() == nil {
		conn, standby, err := l.connect()
		if err != nil {
			l.setState(false, standby, err)
			if standby {
				// Compete for the lease again soon; the database is healthy.
				if !l.sleep(time.Second) {
					return
				}
				continue
			}
			log.Printf("[pg-listener] Connection failed: %v. Retrying in %v...", err, backoff)
			if !l.sleep(backoff) {
				return
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = time.Second
		l.setState(true, false, nil)
		log.Println("[pg-listener] Listening for committed realtime events.")
		l.catchUp()
		l.listenLoop(conn)
		_ = conn.Close(context.Background())
		l.setState(false, false, errors.New("connection closed"))
	}
	log.Println("[pg-listener] Terminating listener loop.")
}

func (l *PostgresListener) sleep(d time.Duration) bool {
	select {
	case <-l.ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// connect subscribes before catch-up so nothing committed in between is
// missed. standby reports a healthy database whose lease another replica holds.
func (l *PostgresListener) connect() (conn *pgx.Conn, standby bool, err error) {
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()
	conn, err = pgx.Connect(ctx, l.dbURL)
	if err != nil {
		return nil, false, err
	}
	if l.LeaderKey != 0 {
		var leader bool
		if err := conn.QueryRow(ctx, "select pg_try_advisory_lock($1)", l.LeaderKey).Scan(&leader); err != nil || !leader {
			_ = conn.Close(context.Background())
			if err != nil {
				return nil, false, err
			}
			return nil, true, errors.New("another replica holds the listener lease")
		}
	}
	if _, err := conn.Exec(ctx, "listen "+NotifyChannel); err != nil {
		_ = conn.Close(context.Background())
		return nil, false, fmt.Errorf("subscribe to realtime events: %w", err)
	}
	return conn, false, nil
}

// catchUp replays events committed while the listener was disconnected.
// Without a cursor (first start or a new leader) clients reconcile instead.
func (l *PostgresListener) catchUp() {
	if l.lastID == 0 || l.store == nil {
		l.resyncAll()
		return
	}
	events, complete, err := l.store.Since(l.ctx, l.lastID)
	if err != nil || !complete {
		if err != nil {
			log.Printf("[pg-listener] Catch-up unavailable: %v", err)
		}
		l.resyncAll()
		return
	}
	for _, event := range events {
		l.publish(event)
	}
}

func (l *PostgresListener) resyncAll() {
	if broker, ok := l.broker.(interface{ BroadcastResync() }); ok {
		broker.BroadcastResync()
		return
	}
	for channel := range l.broker.Stats().ChannelBreakdown {
		l.broker.Publish(domain.NewStreamEvent(channel, "resync", map[string]any{}))
	}
}

func (l *PostgresListener) listenLoop(conn *pgx.Conn) {
	for l.ctx.Err() == nil {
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
					log.Printf("[pg-listener] Keepalive ping failed: %v", pingErr)
					return
				}
				continue
			}
			log.Printf("[pg-listener] Connection error: %v", err)
			return
		}
		if notification != nil {
			l.handleNotification(notification.Payload)
		}
	}
}

type notificationMessage struct {
	ID      int64          `json:"id"`
	Topic   string         `json:"topic"`
	Event   string         `json:"event"`
	Payload map[string]any `json:"payload"`
}

func (l *PostgresListener) handleNotification(raw string) {
	var message notificationMessage
	if err := json.Unmarshal([]byte(raw), &message); err != nil || message.ID <= 0 {
		log.Printf("[pg-listener] Ignoring malformed realtime notification")
		return
	}
	event := &domain.StreamEvent{ID: message.ID, Topic: message.Topic, Event: message.Event, Payload: message.Payload, Priority: domain.PriorityNormal}
	if message.Topic == "" {
		// Oversized events travel by id only.
		if l.store == nil {
			l.resyncAll()
			return
		}
		stored, err := l.store.Get(l.ctx, message.ID)
		if err != nil {
			log.Printf("[pg-listener] Could not read realtime event %d: %v", message.ID, err)
			l.resyncAll()
			return
		}
		event = stored
	}
	l.publish(event)
}

func (l *PostgresListener) publish(event *domain.StreamEvent) {
	if event.ID > l.lastID {
		l.lastID = event.ID
	}
	if !l.seen.add(event.ID) {
		return
	}
	if event.Payload == nil {
		event.Payload = map[string]any{}
	}
	event.Timestamp = domain.NextEventID()
	l.broker.Publish(event)
}

func (l *PostgresListener) Stop() {
	l.cancel()
	l.wg.Wait()
}

// idSet remembers the most recent ids, evicting the oldest first.
type idSet struct {
	ids   map[int64]struct{}
	order []int64
	next  int
}

func newIDSet(capacity int) *idSet {
	return &idSet{ids: make(map[int64]struct{}, capacity), order: make([]int64, 0, capacity)}
}

// add reports whether id was not already present.
func (s *idSet) add(id int64) bool {
	if _, ok := s.ids[id]; ok {
		return false
	}
	if len(s.order) < cap(s.order) {
		s.order = append(s.order, id)
	} else {
		delete(s.ids, s.order[s.next])
		s.order[s.next] = id
		s.next = (s.next + 1) % len(s.order)
	}
	s.ids[id] = struct{}{}
	return true
}
