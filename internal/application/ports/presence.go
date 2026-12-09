package ports

import (
	"context"
	"github.com/havren/serva-realtime/internal/domain"
)

// CheckedPresenceManager preserves per-operation errors for remote adapters.
type CheckedPresenceManager interface {
	AcquireLockChecked(context.Context, domain.TableLock, int) (*domain.TableLock, bool, error)
	ReleaseLockChecked(context.Context, string, string, string) (bool, error)
	GetActiveLocksChecked(context.Context, string) ([]domain.TableLock, error)
}

// PresenceManager defines the contract for real-time table concurrency locks and presence.
type PresenceManager interface {
	// AcquireLock attempts to obtain or refresh an exclusive lock on a table.
	// Returns the effective lock and true if acquired/held by the user, false if held by another staff member.
	AcquireLock(lock domain.TableLock, ttlSeconds int) (*domain.TableLock, bool)
	// ReleaseLock relinquishes the lock if owned by the user. Returns true if released.
	ReleaseLock(branchID, tableID, userID string) bool
	// GetActiveLocks returns all unexpired locks active for the given branch.
	GetActiveLocks(branchID string) []domain.TableLock
	// Close halts any background TTL sweep routines.
	Close()
}
