package ports

import "github.com/havren/thaliq-realtime/internal/domain"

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
