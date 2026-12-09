package shared

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	"github.com/havren/serva-realtime/internal/domain"
	"github.com/redis/go-redis/v9"
)

type presenceChange struct {
	client domain.Client
	remove bool
}

// Connections are expiring members, so crashed replicas cannot remain online forever.
var onlineScript = redis.NewScript(`
local clock=redis.call('TIME')
local now=tonumber(clock[1])*1000+math.floor(tonumber(clock[2])/1000)
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now)
if ARGV[1]=='touch' then for i=2,#ARGV do redis.call('ZADD',KEYS[1],now+30000,ARGV[i]) end end
if ARGV[1]=='remove' then redis.call('ZREM',KEYS[1],ARGV[2]) end
redis.call('EXPIRE',KEYS[1],60)
return redis.call('ZCARD',KEYS[1])
`)

func (b *Broker) onlineKey(topic string) string {
	return fmt.Sprintf("%s:online:%x", b.key, sha256.Sum256([]byte(topic)))
}
func (b *Broker) touchPresence(c domain.Client, remove bool) {
	parts := strings.Split(c.Channel(), ":")
	if len(parts) != 3 || parts[0] != "branch" {
		return
	}
	ctx, cancel := context.WithTimeout(b.ctx, 3*time.Second)
	defer cancel()
	op := "touch"
	if remove {
		op = "remove"
	}
	if err := onlineScript.Run(ctx, b.client, []string{b.onlineKey(c.Channel())}, op, c.ID()).Err(); err != nil {
		b.healthy.Store(false)
		return
	}
	b.broadcastPresence(parts[1])
}
func (b *Broker) BranchPresence(branch string) map[string]bool {
	result := map[string]bool{}
	ctx, cancel := context.WithTimeout(b.ctx, 3*time.Second)
	defer cancel()
	for _, role := range []string{"kitchen", "waiter", "cashier"} {
		n, err := onlineScript.Run(ctx, b.client, []string{b.onlineKey("branch:" + branch + ":" + role)}, "count", "").Int()
		if err != nil {
			b.healthy.Store(false)
		}
		result[role+"Online"] = err == nil && n > 0
	}
	return result
}
func (b *Broker) broadcastPresence(branch string) {
	online := b.BranchPresence(branch)
	payload := map[string]any{"branchId": branch}
	roles := []string{}
	for _, role := range []string{"kitchen", "waiter", "cashier"} {
		payload[role+"Online"] = online[role+"Online"]
		if online[role+"Online"] {
			roles = append(roles, role)
		}
	}
	payload["activeRoles"] = roles
	for _, role := range []string{"kitchen", "waiter", "cashier"} {
		b.Publish(domain.NewStreamEvent("branch:"+branch+":"+role, "presence.update", payload))
	}
}
func (b *Broker) refreshPresence() {
	defer b.wg.Done()
	timer := time.NewTicker(10 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case change := <-b.presenceChanges:
			b.touchPresence(change.client, change.remove)
		case <-timer.C:
			b.connections.Lock()
			clients := make([]domain.Client, 0, len(b.clients))
			for c := range b.clients {
				clients = append(clients, c)
			}
			b.connections.Unlock()
			branches := map[string]bool{}
			groups := map[string][]interface{}{}
			for _, c := range clients {
				parts := strings.Split(c.Channel(), ":")
				if len(parts) != 3 || parts[0] != "branch" {
					continue
				}
				if groups[c.Channel()] == nil {
					groups[c.Channel()] = []interface{}{"touch"}
				}
				groups[c.Channel()] = append(groups[c.Channel()], c.ID())
				branches[parts[1]] = true
			}
			for topic, args := range groups {
				ctx, cancel := context.WithTimeout(b.ctx, 3*time.Second)
				err := onlineScript.Run(ctx, b.client, []string{b.onlineKey(topic)}, args...).Err()
				cancel()
				if err != nil {
					b.healthy.Store(false)
					break
				}
			}
			for branch := range branches {
				b.broadcastPresence(branch)
			}
		}
	}
}
