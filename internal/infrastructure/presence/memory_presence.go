package presence

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/havren/thaliq-realtime/internal/application/ports"
	"github.com/havren/thaliq-realtime/internal/domain"
)

const (
	defaultLockTTLSeconds = 10
	sweepInterval         = 5 * time.Second
)

// MemoryPresenceManager implements ports.PresenceManager using in-memory mutex-guarded state.
type MemoryPresenceManager struct {
	mu     sync.RWMutex
	locks  map[string]domain.TableLock
	ctx    context.Context
	cancel context.CancelFunc
}

var _ ports.PresenceManager = (*MemoryPresenceManager)(nil)

// NewMemoryPresenceManager initializes the in-memory presence lock registry.
func NewMemoryPresenceManager() *MemoryPresenceManager {
	ctx, cancel := context.WithCancel(context.Background())
	mgr := &MemoryPresenceManager{
		locks:  make(map[string]domain.TableLock),
		ctx:    ctx,
		cancel: cancel,
	}

	go mgr.startSweepLoop()
	return mgr
}

func (m *MemoryPresenceManager) lockKey(branchID, tableID string) string {
	return fmt.Sprintf("%s:%s", branchID, tableID)
}

func (m *MemoryPresenceManager) AcquireLock(lock domain.TableLock, ttlSeconds int) (*domain.TableLock, bool) {
	if ttlSeconds <= 0 {
		ttlSeconds = defaultLockTTLSeconds
	}

	nowMs := time.Now().UnixMilli()
	expiresAt := nowMs + int64(ttlSeconds*1000)
	key := m.lockKey(lock.BranchID, lock.TableID)

	m.mu.Lock()
	defer m.mu.Unlock()

	existing, found := m.locks[key]
	if found && !existing.IsExpired(nowMs) {
		// If held by the same user, refresh expiration lease
		if existing.UserID == lock.UserID {
			existing.ExpiresAt = expiresAt
			m.locks[key] = existing
			return &existing, true
		}
		// Held by another staff member — conflict
		return &existing, false
	}

	// Unclaimed or expired lock: acquire lease
	lock.AcquiredAt = nowMs
	lock.ExpiresAt = expiresAt
	m.locks[key] = lock

	return &lock, true
}

func (m *MemoryPresenceManager) ReleaseLock(branchID, tableID, userID string) bool {
	key := m.lockKey(branchID, tableID)

	m.mu.Lock()
	defer m.mu.Unlock()

	existing, found := m.locks[key]
	if !found {
		return false
	}

	if existing.UserID == userID || existing.IsExpired(time.Now().UnixMilli()) {
		delete(m.locks, key)
		return true
	}

	return false
}

func (m *MemoryPresenceManager) GetActiveLocks(branchID string) []domain.TableLock {
	nowMs := time.Now().UnixMilli()
	m.mu.RLock()
	defer m.mu.RUnlock()

	active := make([]domain.TableLock, 0)
	for _, lock := range m.locks {
		if lock.BranchID == branchID && !lock.IsExpired(nowMs) {
			active = append(active, lock)
		}
	}

	return active
}

func (m *MemoryPresenceManager) startSweepLoop() {
	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.sweepExpired()
		}
	}
}

func (m *MemoryPresenceManager) sweepExpired() {
	nowMs := time.Now().UnixMilli()
	m.mu.Lock()
	defer m.mu.Unlock()

	for key, lock := range m.locks {
		if lock.IsExpired(nowMs) {
			delete(m.locks, key)
		}
	}
}

func (m *MemoryPresenceManager) Close() {
	m.cancel()
}
