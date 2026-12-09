package usecase

import (
	"context"
	"fmt"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/domain"
)

// PresenceUseCase orchestrates table concurrency locks and real-time broadcasts.
type PresenceUseCase struct {
	presence ports.PresenceManager
	broker   ports.EventBroker
}

// NewPresenceUseCase constructs a PresenceUseCase with injected presence manager and broker.
func NewPresenceUseCase(presence ports.PresenceManager, broker ports.EventBroker) *PresenceUseCase {
	return &PresenceUseCase{
		presence: presence,
		broker:   broker,
	}
}

// AcquireTableLock attempts to obtain or refresh an exclusive lease on a dining table.
func (uc *PresenceUseCase) AcquireTableLock(ctx context.Context, branchID, tableID, userID, userName, userRole string, ttlSeconds int) (*domain.TableLock, bool, error) {
	lock := domain.TableLock{
		BranchID: branchID,
		TableID:  tableID,
		UserID:   userID,
		UserName: userName,
		UserRole: userRole,
	}

	var effectiveLock *domain.TableLock
	var acquired bool
	if manager, ok := uc.presence.(ports.CheckedPresenceManager); ok {
		var err error
		effectiveLock, acquired, err = manager.AcquireLockChecked(ctx, lock, ttlSeconds)
		if err != nil {
			return nil, false, err
		}
	} else {
		effectiveLock, acquired = uc.presence.AcquireLock(lock, ttlSeconds)
	}
	if acquired {
		// Broadcast to all waiters in branch immediately (<0.2ms)
		topic := fmt.Sprintf("branch:%s:waiter", branchID)
		event := domain.NewStreamEvent(topic, "presence.table_locked", effectiveLock)
		uc.broker.Publish(event)
	}

	return effectiveLock, acquired, nil
}

// ReleaseTableLock relinquishes the active lock on a table and notifies the branch.
func (uc *PresenceUseCase) ReleaseTableLock(ctx context.Context, branchID, tableID, userID string) (bool, error) {
	var released bool
	if manager, ok := uc.presence.(ports.CheckedPresenceManager); ok {
		var err error
		released, err = manager.ReleaseLockChecked(ctx, branchID, tableID, userID)
		if err != nil {
			return false, err
		}
	} else {
		released = uc.presence.ReleaseLock(branchID, tableID, userID)
	}
	if released {
		topic := fmt.Sprintf("branch:%s:waiter", branchID)
		event := domain.NewStreamEvent(topic, "presence.table_unlocked", map[string]string{
			"branch_id": branchID,
			"table_id":  tableID,
			"user_id":   userID,
		})
		uc.broker.Publish(event)
	}

	return released, nil
}

// GetActiveBranchLocks lists all ongoing table locks in a branch.
func (uc *PresenceUseCase) GetActiveBranchLocks(ctx context.Context, branchID string) ([]domain.TableLock, error) {
	if manager, ok := uc.presence.(ports.CheckedPresenceManager); ok {
		return manager.GetActiveLocksChecked(ctx, branchID)
	}
	return uc.presence.GetActiveLocks(branchID), nil
}
