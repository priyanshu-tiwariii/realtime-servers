package domain

// TableLock represents an exclusive temporary reservation of a dining table by staff.
type TableLock struct {
	BranchID   string `json:"branch_id"`
	TableID    string `json:"table_id"`
	UserID     string `json:"user_id"`
	UserName   string `json:"user_name"`
	UserRole   string `json:"user_role"`
	AcquiredAt int64  `json:"acquired_at"`
	ExpiresAt  int64  `json:"expires_at"`
}

// IsExpired checks if the lock lease has expired.
func (l *TableLock) IsExpired(nowMs int64) bool {
	return nowMs >= l.ExpiresAt
}
