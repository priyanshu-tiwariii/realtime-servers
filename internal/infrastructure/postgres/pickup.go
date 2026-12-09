package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/delivery/http/v1/handlers"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type pickupRevocation struct {
	version int64
	seenAt  time.Time
}

type PickupRelay struct {
	pool       *pgxpool.Pool
	events     ports.EventBroker
	pushURL    string
	secret     string
	httpClient *http.Client
	mu         sync.RWMutex
	validated  time.Time
	cursor     int64
	revoked    map[string]pickupRevocation
	wg         sync.WaitGroup
}

func NewPickupRelay(ctx context.Context, databaseURL string, events ports.EventBroker, pushURL, secret string) (*PickupRelay, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 12
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &PickupRelay{pool: pool, events: events, pushURL: pushURL, secret: secret,
		httpClient: &http.Client{Timeout: 4 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		revoked:    make(map[string]pickupRevocation)}, nil
}

// Start launches background revocation tracking and pickup job dispatch.
func (p *PickupRelay) Start(ctx context.Context, databaseURL string) {
	p.wg.Add(2)
	go func() {
		defer p.wg.Done()
		p.TrackRevocations(ctx)
	}()
	go func() {
		defer p.wg.Done()
		p.Dispatch(ctx, databaseURL)
	}()
}

// Close waits for background pickup workers to stop before closing the pool.
func (p *PickupRelay) Close() {
	p.wg.Wait()
	p.pool.Close()
}

func (p *PickupRelay) Allowed(g handlers.PickupGrant) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return time.Since(p.validated) <= 20*time.Second &&
		p.revoked["r:"+g.RestaurantID].version <= g.AuthVersion &&
		p.revoked["s:"+g.StaffID].version <= g.AuthVersion &&
		p.revoked["t:"+g.SessionID].version <= g.AuthVersion
}

func (p *PickupRelay) SetLease(ctx context.Context, g handlers.PickupGrant, until *time.Time, renew bool) bool {
	var ok bool
	err := p.pool.QueryRow(ctx, "select public.set_waiter_pickup_relay_lease($1,$2,$3,$4,$5,$6,$7,$8)",
		g.RestaurantID, g.BranchID, g.StaffID, g.DeviceID, g.SessionID, g.ConnectionID, until, renew).Scan(&ok)
	return err == nil && ok
}

func (p *PickupRelay) TrackRevocations(ctx context.Context) {
	ticker := time.NewTicker(4 * time.Second)
	defer ticker.Stop()
	for {
		readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		if err := p.readRevocations(readCtx); err != nil && ctx.Err() == nil {
			log.Print("[pickup] authorization feed unavailable")
		}
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *PickupRelay) readRevocations(ctx context.Context) error {
	now := time.Now()
	for {
		rows, err := p.pool.Query(ctx, "select cursor,restaurant_id::text,staff_id::text,session_id::text from public.read_waiter_pickup_revocations($1,500)", p.cursor)
		if err != nil {
			return err
		}
		type change struct {
			id    int64
			scope string
		}
		var batch []change
		for rows.Next() {
			var version int64
			var restaurant string
			var staff, session *string
			if err := rows.Scan(&version, &restaurant, &staff, &session); err != nil {
				rows.Close()
				return err
			}
			scope := "r:" + restaurant
			if session != nil {
				scope = "t:" + *session
			} else if staff != nil {
				scope = "s:" + *staff
			}
			batch = append(batch, change{version, scope})
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		p.mu.Lock()
		for _, item := range batch {
			p.revoked[item.scope] = pickupRevocation{version: item.id, seenAt: now}
			p.cursor = item.id
		}
		if len(batch) < 500 {
			p.validated = now
			for scope, change := range p.revoked {
				if now.Sub(change.seenAt) > 6*time.Minute {
					delete(p.revoked, scope)
				}
			}
		}
		p.mu.Unlock()
		if len(batch) < 500 {
			return nil
		}
	}
}

type pickupJob struct {
	Id            int64  `json:"id"`
	Lease         string `json:"lease_id"`
	Retry         bool   `json:"retry"`
	event, branch string
	staff, device *string
	payload, push json.RawMessage
}

// Start every leased job immediately. Both budgets fit within the SQL lease.
const (
	pickupBatchSize     = 16
	pickupWorkTimeout   = 7 * time.Second
	pickupFinishTimeout = 2 * time.Second
)

// LISTEN wakes new work immediately. The timeout also recovers leased jobs
// after a worker crashes and advances offers whose pickup windows have elapsed.
func (p *PickupRelay) Dispatch(ctx context.Context, databaseURL string) {
	for ctx.Err() == nil {
		if err := p.dispatch(ctx, databaseURL); err != nil && ctx.Err() == nil {
			log.Print("[pickup] dispatch will retry")
			timer := time.NewTimer(2 * time.Second)
			select {
			case <-ctx.Done():
			case <-timer.C:
			}
			timer.Stop()
		}
	}
}

func (p *PickupRelay) dispatch(ctx context.Context, databaseURL string) error {
	connect, cancel := context.WithTimeout(ctx, 4*time.Second)
	listener, err := pgx.Connect(connect, databaseURL)
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = listener.Close(closeCtx)
	}()
	if _, err := listener.Exec(ctx, "listen waiter_pickup_work"); err != nil {
		return err
	}
	for ctx.Err() == nil {
		count, err := p.drain(ctx)
		if err != nil {
			return err
		}
		if count == pickupBatchSize {
			continue
		}
		wait, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err = listener.WaitForNotification(wait)
		timedOut := wait.Err() == context.DeadlineExceeded
		cancel()
		if err != nil && !timedOut {
			return err
		}
		if timedOut {
			pingCtx, pingCancel := context.WithTimeout(ctx, 2*time.Second)
			pingErr := listener.Ping(pingCtx)
			pingCancel()
			if pingErr != nil {
				return pingErr
			}
		}
	}
	return ctx.Err()
}

func (p *PickupRelay) drain(parent context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(parent, pickupWorkTimeout)
	defer cancel()
	if _, err := p.pool.Exec(ctx, "select public.advance_waiter_pickup_event_branches()"); err != nil {
		return 0, err
	}
	rows, err := p.pool.Query(ctx, "select id,lease_id::text,event,branch_id::text,staff_id::text,device_id::text,payload,push from public.claim_waiter_pickup_events($1)", pickupBatchSize)
	if err != nil {
		return 0, err
	}
	var jobs []pickupJob
	for rows.Next() {
		var j pickupJob
		if err := rows.Scan(&j.Id, &j.Lease, &j.event, &j.branch, &j.staff, &j.device, &j.payload, &j.push); err != nil {
			rows.Close()
			return 0, err
		}
		jobs = append(jobs, j)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(jobs) == 0 {
		return len(jobs), err
	}
	var work sync.WaitGroup
	work.Add(len(jobs))
	for index := range jobs {
		go func(job *pickupJob) {
			defer work.Done()
			job.Retry = ctx.Err() != nil || !p.deliver(ctx, *job)
		}(&jobs[index])
	}
	work.Wait()
	cancel()
	results, err := json.Marshal(jobs)
	if err != nil {
		return len(jobs), err
	}
	finish, stop := context.WithTimeout(context.WithoutCancel(parent), pickupFinishTimeout)
	defer stop()
	_, err = p.pool.Exec(finish, "select public.finish_waiter_pickup_event(r.id,r.lease_id,r.retry) from jsonb_to_recordset($1::jsonb) as r(id bigint,lease_id uuid,retry boolean)", results)
	return len(jobs), err
}

func (p *PickupRelay) deliver(ctx context.Context, j pickupJob) bool {
	if len(j.payload) == 0 {
		return true
	}
	var payload map[string]any
	if json.Unmarshal(j.payload, &payload) != nil {
		return false
	}
	topic := "branch:" + j.branch + ":waiter"
	if j.event == "pickup.offer" {
		if len(j.push) > 0 {
			return p.sendPush(ctx, j)
		}
		if j.staff == nil || j.device == nil {
			return true
		}
		topic = handlers.PickupDeviceTopic(j.branch, *j.staff, *j.device)
	}
	return handlers.PublishPickup(ctx, p.events, topic, j.event, payload) == nil
}

func (p *PickupRelay) sendPush(ctx context.Context, j pickupJob) bool {
	if p.pushURL == "" {
		return false
	}
	body, err := json.Marshal(map[string]any{"branchId": j.branch, "offer": j.payload, "subscription": j.push})
	if err != nil {
		return false
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, p.pushURL, bytes.NewReader(body))
	if err != nil {
		return false
	}
	request.Header.Set("Authorization", "Bearer "+p.secret)
	request.Header.Set("Content-Type", "application/json")
	response, err := p.httpClient.Do(request)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	return response.StatusCode == http.StatusNoContent
}
