package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const orderPushBatchSize = 16

type OrderPushRelay struct {
	pool        *pgxpool.Pool
	databaseURL string
	callbackURL string
	secret      string
	client      *http.Client
	wg          sync.WaitGroup
}

type orderPushTarget struct {
	RestaurantID   string `json:"restaurantId"`
	BranchID       string `json:"branchId"`
	OrderID        string `json:"orderId"`
	SubscriptionID string `json:"subscriptionId"`
}

type orderPushJob struct {
	id     int64
	lease  string
	target orderPushTarget
}

type orderPushResult struct {
	ID     int64  `json:"id"`
	Lease  string `json:"lease_id"`
	Result string `json:"result"`
}

func NewOrderPushRelay(ctx context.Context, databaseURL, callbackURL, secret string) (*OrderPushRelay, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse order push database configuration: %w", err)
	}
	cfg.MaxConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open order push database pool: %w", err)
	}
	return &OrderPushRelay{pool: pool, databaseURL: databaseURL, callbackURL: callbackURL, secret: secret,
		client: &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}, nil
}

func (p *OrderPushRelay) Start(ctx context.Context) {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for ctx.Err() == nil {
			err := p.dispatch(ctx)
			if ctx.Err() != nil {
				return
			}
			slog.Warn("order push worker will reconnect", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
		}
	}()
}

func (p *OrderPushRelay) Close() {
	p.wg.Wait()
	p.pool.Close()
}

func (p *OrderPushRelay) dispatch(ctx context.Context) error {
	connect, cancel := context.WithTimeout(ctx, 4*time.Second)
	listener, err := pgx.Connect(connect, p.databaseURL)
	cancel()
	if err != nil {
		return fmt.Errorf("connect order push listener: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := listener.Close(closeCtx); err != nil {
			slog.Debug("order push listener close failed", "error", err)
		}
	}()

	listen, stop := context.WithTimeout(ctx, 3*time.Second)
	_, err = listener.Exec(listen, "listen order_created_push_events")
	stop()
	if err != nil {
		return fmt.Errorf("subscribe to order push wakeups: %w", err)
	}

	for ctx.Err() == nil {
		count, err := p.drain(ctx)
		if err != nil {
			return err
		}
		if count == orderPushBatchSize {
			continue
		}
		// Polling recovers missed wakeups, scheduled retries and abandoned leases.
		wait, stop := context.WithTimeout(ctx, 2*time.Second)
		_, err = listener.WaitForNotification(wait)
		timedOut := wait.Err() == context.DeadlineExceeded
		stop()
		if err != nil && !timedOut {
			return fmt.Errorf("wait for order push work: %w", err)
		}
		if timedOut {
			ping, stop := context.WithTimeout(ctx, 2*time.Second)
			err = listener.Ping(ping)
			stop()
			if err != nil {
				return fmt.Errorf("check order push listener: %w", err)
			}
		}
	}
	return ctx.Err()
}

func (p *OrderPushRelay) drain(ctx context.Context) (int, error) {
	claim, cancel := context.WithTimeout(ctx, 4*time.Second)
	rows, err := p.pool.Query(claim, `select id, lease_id::text, restaurant_id::text, branch_id::text, order_id::text, subscription_id::text
		from public.claim_order_created_push_jobs($1)`, orderPushBatchSize)
	if err != nil {
		cancel()
		return 0, fmt.Errorf("claim order push jobs: %w", err)
	}
	jobs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (orderPushJob, error) {
		var j orderPushJob
		err := row.Scan(&j.id, &j.lease, &j.target.RestaurantID, &j.target.BranchID, &j.target.OrderID, &j.target.SubscriptionID)
		return j, err
	})
	cancel()
	if err != nil {
		return 0, fmt.Errorf("read claimed order push jobs: %w", err)
	}
	if len(jobs) == 0 {
		return 0, nil
	}

	var workers sync.WaitGroup
	results := make([]orderPushResult, len(jobs))
	for i, job := range jobs {
		workers.Add(1)
		go func() {
			defer workers.Done()
			result, err := p.deliver(ctx, job.target)
			if err != nil && ctx.Err() == nil {
				slog.Warn("order push callback failed", "job_id", job.id, "error", err)
			}
			results[i] = orderPushResult{ID: job.id, Lease: job.lease, Result: result}
		}()
	}
	workers.Wait()

	body, err := json.Marshal(results)
	if err != nil {
		return len(jobs), fmt.Errorf("encode order push results: %w", err)
	}
	// Complete leases even during shutdown so cancelled jobs can be retried promptly.
	finish, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	_, err = p.pool.Exec(finish, `select public.finish_order_created_push_job(r.id, r.lease_id, r.result)
		from jsonb_to_recordset($1::jsonb) as r(id bigint, lease_id uuid, result text)`, body)
	if err != nil {
		return len(jobs), fmt.Errorf("complete order push leases: %w", err)
	}
	return len(jobs), nil
}

func (p *OrderPushRelay) deliver(ctx context.Context, target orderPushTarget) (string, error) {
	body, err := json.Marshal(target)
	if err != nil {
		return "retry", fmt.Errorf("encode order push target: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, p.callbackURL, bytes.NewReader(body))
	if err != nil {
		return "retry", fmt.Errorf("create order push request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+p.secret)
	request.Header.Set("Content-Type", "application/json")
	response, err := p.client.Do(request)
	if err != nil {
		return "retry", fmt.Errorf("send order push request: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "retry", fmt.Errorf("order push callback returned HTTP %d", response.StatusCode)
	}
	var payload struct {
		Outcome string `json:"outcome"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1024)).Decode(&payload); err != nil {
		return "retry", fmt.Errorf("decode order push callback response: %w", err)
	}
	switch payload.Outcome {
	case "accepted":
		return "sent", nil
	case "permanent":
		return "discard", nil
	case "retryable":
		return "retry", nil
	default:
		return "retry", fmt.Errorf("unexpected order push callback outcome")
	}
}
