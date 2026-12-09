package shared

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/havren/serva-realtime/internal/domain"
	"github.com/redis/go-redis/v9"
	"sync/atomic"
	"time"
)

// Presence uses one expiring hash per branch, pruned atomically using Redis time.
// A branch hash avoids unbounded SCAN calls for listing its active table leases.
type Presence struct {
	client  *redis.Client
	prefix  string
	healthy atomic.Bool
}

func NewPresence(client *redis.Client, prefix string) *Presence {
	p := &Presence{client: client, prefix: prefix}
	p.healthy.Store(true)
	return p
}
func (p *Presence) key(branch string) string {
	return fmt.Sprintf("%s:leases:%x", p.prefix, sha256.Sum256([]byte(branch)))
}

var leaseScript = redis.NewScript(`
local clock=redis.call('TIME')
local now=tonumber(clock[1])*1000+math.floor(tonumber(clock[2])/1000)
local all=redis.call('HGETALL',KEYS[1])
for i=1,#all,2 do if cjson.decode(all[i+1]).expires_at<=now then redis.call('HDEL',KEYS[1],all[i]) end end
local op=ARGV[1]
if op=='list' then return redis.call('HVALS',KEYS[1]) end
local existing=redis.call('HGET',KEYS[1],ARGV[2])
if op=='release' then
 if existing and cjson.decode(existing).user_id==ARGV[3] then redis.call('HDEL',KEYS[1],ARGV[2]); return 1 end
 return 0
end
local proposed=cjson.decode(ARGV[3])
if existing then
 local old=cjson.decode(existing)
 if old.user_id~=proposed.user_id then return {0,existing} end
 proposed=old
end
proposed.acquired_at=proposed.acquired_at or now
if proposed.acquired_at==0 then proposed.acquired_at=now end
proposed.expires_at=now+tonumber(ARGV[4])*1000
local value=cjson.encode(proposed)
redis.call('HSET',KEYS[1],ARGV[2],value)
redis.call('EXPIRE',KEYS[1],301)
return {1,value}
`)

func (p *Presence) AcquireLock(lock domain.TableLock, ttl int) (*domain.TableLock, bool) {
	value, ok, _ := p.AcquireLockChecked(context.Background(), lock, ttl)
	return value, ok
}
func (p *Presence) AcquireLockChecked(parent context.Context, lock domain.TableLock, ttl int) (*domain.TableLock, bool, error) {
	if ttl <= 0 {
		ttl = 10
	}
	if ttl > 300 {
		ttl = 300
	}
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	raw, err := json.Marshal(lock)
	if err != nil {
		p.healthy.Store(false)
		return nil, false, domain.ErrUnavailable
	}
	result, err := leaseScript.Run(ctx, p.client, []string{p.key(lock.BranchID)}, "acquire", lock.TableID, string(raw), ttl).Slice()
	p.healthy.Store(err == nil)
	if err != nil {
		return nil, false, domain.ErrUnavailable
	}
	var effective domain.TableLock
	if len(result) != 2 {
		return nil, false, domain.ErrUnavailable
	}
	value, ok := result[1].(string)
	if !ok || json.Unmarshal([]byte(value), &effective) != nil {
		p.healthy.Store(false)
		return nil, false, domain.ErrUnavailable
	}
	return &effective, result[0] == int64(1), nil
}
func (p *Presence) ReleaseLock(branch, table, user string) bool {
	value, _ := p.ReleaseLockChecked(context.Background(), branch, table, user)
	return value
}
func (p *Presence) ReleaseLockChecked(parent context.Context, branch, table, user string) (bool, error) {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	n, err := leaseScript.Run(ctx, p.client, []string{p.key(branch)}, "release", table, user).Int()
	p.healthy.Store(err == nil)
	if err != nil {
		return false, domain.ErrUnavailable
	}
	return n == 1, nil
}
func (p *Presence) GetActiveLocks(branch string) []domain.TableLock {
	value, _ := p.GetActiveLocksChecked(context.Background(), branch)
	return value
}
func (p *Presence) GetActiveLocksChecked(parent context.Context, branch string) ([]domain.TableLock, error) {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	values, err := leaseScript.Run(ctx, p.client, []string{p.key(branch)}, "list").StringSlice()
	p.healthy.Store(err == nil)
	if err != nil {
		return nil, domain.ErrUnavailable
	}
	locks := make([]domain.TableLock, 0, len(values))
	for _, value := range values {
		var lock domain.TableLock
		if json.Unmarshal([]byte(value), &lock) == nil {
			locks = append(locks, lock)
		}
	}
	return locks, nil
}
func (p *Presence) IsHealthy() bool { return p.healthy.Load() }
func (p *Presence) Close()          {}
